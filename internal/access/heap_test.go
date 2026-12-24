package access

import (
	"bytes"
	"fmt"
	"math"
	"math/rand"
	"reflect"
	"strings"
	"testing"

	"thoth/internal/buffer"
	"thoth/internal/errs"
	"thoth/internal/storage"
	"thoth/internal/txn"
)

func newPool(t testing.TB, frames int) *buffer.Pool {
	t.Helper()
	d, err := storage.OpenDiskManager(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { d.Close() })
	return buffer.New(d, frames)
}

func begin(t testing.TB) *txn.Txn {
	m := txn.NewManager(2, txn.NewStatusTable())
	t.Cleanup(m.Close)
	return m.Begin()
}

var mixedCols = []Column{
	{Name: "id", Type: TypeInt},
	{Name: "d", Type: TypeDouble, Nullable: true},
	{Name: "b", Type: TypeBool, Nullable: true},
	{Name: "s", Type: TypeVarchar, Len: 100, Nullable: true},
	{Name: "ts", Type: TypeTimestamp, Nullable: true},
}

// mixedRow derives a row from its id, so a scan can check it without a copy.
func mixedRow(i int64) []Value {
	r := []Value{Int(i), Double(float64(i) / 3), Bool(i%2 == 0), Varchar(fmt.Sprintf("row-%d-%s", i, strings.Repeat("x", int(i%40)))), Timestamp(i * 1_000_003)}
	if i%7 == 0 {
		r[1+i%4] = Null(r[1+i%4].Type)
	}
	return r
}

// Acceptance check for M3: 1M rows of mixed types round-trip.
func TestMillionRowsRoundTrip(t *testing.T) {
	n := int64(1_000_000)
	if testing.Short() {
		n = 50_000
	}
	pool := newPool(t, 2048) // 16 MB, so most pages are evicted and read back
	tx := begin(t)
	h, err := CreateHeap(pool, tx, 1, 1)
	if err != nil {
		t.Fatal(err)
	}
	for i := int64(0); i < n; i++ {
		tup, err := EncodeTuple(mixedCols, mixedRow(i))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := h.Insert(tx, tup); err != nil {
			t.Fatal(err)
		}
	}
	seen := make([]bool, n)
	got := make([]Value, len(mixedCols))
	it := h.Scan(tx)
	count := int64(0)
	for {
		_, tup, ok, err := it.Next()
		if err != nil {
			t.Fatal(err)
		}
		if !ok {
			break
		}
		if err := DecodeTuple(mixedCols, tup, got); err != nil {
			t.Fatal(err)
		}
		id := got[0].I
		if seen[id] {
			t.Fatalf("row %d twice", id)
		}
		seen[id] = true
		if want := mixedRow(id); !reflect.DeepEqual(got, want) {
			t.Fatalf("row %d: got %v want %v", id, got, want)
		}
		count++
	}
	if count != n {
		t.Fatalf("scanned %d rows, want %d", count, n)
	}
}

// Second half of the M3 check: deleted slots are reused.
func TestDeletedSlotsReused(t *testing.T) {
	pool := newPool(t, 256)
	tx := begin(t)
	h, _ := CreateHeap(pool, tx, 1, 1)
	insert := func(from, to int64) {
		for i := from; i < to; i++ {
			tup, _ := EncodeTuple(mixedCols, []Value{Int(i), Double(1), Bool(true), Varchar("fixed size"), Timestamp(0)})
			if _, err := h.Insert(tx, tup); err != nil {
				t.Fatal(err)
			}
		}
	}
	insert(0, 20000)
	pages := h.Pages()
	for round := int64(1); round <= 5; round++ {
		dead := map[uint32][]uint16{}
		it := h.Scan(tx)
		k := 0
		for {
			rid, _, ok, err := it.Next()
			if err != nil {
				t.Fatal(err)
			}
			if !ok {
				break
			}
			if k++; k%2 == 0 {
				if err := h.MarkDeleted(tx, rid); err != nil {
					t.Fatal(err)
				}
				dead[rid.Page.Page] = append(dead[rid.Page.Page], rid.Slot)
			}
		}
		for p, slots := range dead {
			if err := h.FreeSlots(0, p, slots); err != nil {
				t.Fatal(err)
			}
		}
		insert(round*100000, round*100000+10000)
		if h.Pages() != pages {
			t.Fatalf("round %d: heap grew from %d to %d pages", round, pages, h.Pages())
		}
	}
	// A heap opened afresh must find the same space through its rebuilt map.
	h2 := OpenHeap(pool, 1)
	if err := h2.load(); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(u16bytes(h.fsm.tree), u16bytes(h2.fsm.tree)) {
		t.Fatal("rebuilt free-space map differs")
	}
	if h2.Rows.Load() != 20000 {
		t.Fatalf("row estimate %d, want 20000", h2.Rows.Load())
	}
}

func u16bytes(v []uint16) []byte { return []byte(fmt.Sprint(v)) }

func TestRowTooLarge(t *testing.T) {
	cols := []Column{{Name: "a", Type: TypeVarchar, Len: 4000}, {Name: "b", Type: TypeVarchar, Len: 4000}, {Name: "c", Type: TypeVarchar, Len: 4000}}
	big := Varchar(strings.Repeat("z", 4000))
	if _, err := EncodeTuple(cols, []Value{big, big, big}); errs.CodeOf(err) != errs.ProgramLimit {
		t.Fatalf("err = %v", err)
	}
	max := storage.MaxTupleSize - storage.TupleHeaderSize - 1 - 6 - 8000
	tup, err := EncodeTuple(cols, []Value{big, big, Varchar(strings.Repeat("z", max))})
	if err != nil {
		t.Fatal(err)
	}
	h, _ := CreateHeap(newPool(t, 8), begin(t), 1, 1)
	if _, err := h.Insert(begin(t), tup); err != nil {
		t.Fatalf("largest row rejected: %v", err)
	}
}

func TestColumnChecks(t *testing.T) {
	cols := []Column{{Name: "s", Type: TypeVarchar, Len: 3}, {Name: "i", Type: TypeInt, Nullable: true}}
	for _, c := range []struct {
		vals []Value
		code string
	}{
		{[]Value{Varchar("abcd"), Int(1)}, errs.StringTooLong},
		{[]Value{Null(TypeVarchar), Int(1)}, errs.NotNullViolation},
		{[]Value{Varchar("abc"), Double(1)}, errs.DatatypeMismatch},
		{[]Value{Varchar("a\x00"), Int(1)}, errs.InvalidCharacter},
	} {
		if _, err := EncodeTuple(cols, c.vals); errs.CodeOf(err) != c.code {
			t.Errorf("%v: err = %v, want %s", c.vals, err, c.code)
		}
	}
}

func randomValue(rng *rand.Rand, typ Type) Value {
	if rng.Intn(10) == 0 {
		return Null(typ)
	}
	switch typ {
	case TypeInt, TypeTimestamp:
		v := int64(rng.Uint64())
		if rng.Intn(2) == 0 {
			v = int64(rng.Intn(20) - 10)
		}
		return Value{Type: typ, I: v}
	case TypeDouble:
		special := []float64{0, math.Copysign(0, -1), math.Inf(1), math.Inf(-1), math.NaN(), 1, -1, math.MaxFloat64, math.SmallestNonzeroFloat64}
		if rng.Intn(2) == 0 {
			return Double(special[rng.Intn(len(special))])
		}
		return Double(rng.NormFloat64() * math.Pow(10, float64(rng.Intn(20)-10)))
	case TypeBool:
		return Bool(rng.Intn(2) == 0)
	}
	b := make([]byte, rng.Intn(6))
	for i := range b {
		b[i] = byte(1 + rng.Intn(255))
	}
	return Varchar(string(b))
}

func FuzzDecodeTuple(f *testing.F) {
	for i := int64(0); i < 10; i++ {
		tup, _ := EncodeTuple(mixedCols, mixedRow(i))
		f.Add(tup)
	}
	f.Fuzz(func(t *testing.T, b []byte) {
		vals := make([]Value, len(mixedCols))
		_ = DecodeTuple(mixedCols, b, vals) // must not panic
	})
}

func FuzzTupleRoundTrip(f *testing.F) {
	f.Add(int64(1))
	f.Fuzz(func(t *testing.T, seed int64) {
		rng := rand.New(rand.NewSource(seed))
		cols := make([]Column, 1+rng.Intn(20))
		vals := make([]Value, len(cols))
		for i := range cols {
			cols[i] = Column{Type: Type(1 + rng.Intn(5)), Len: 100, Nullable: true}
			vals[i] = randomValue(rng, cols[i].Type)
		}
		tup, err := EncodeTuple(cols, vals)
		if err != nil {
			t.Fatal(err)
		}
		got := make([]Value, len(cols))
		if err := DecodeTuple(cols, tup, got); err != nil {
			t.Fatal(err)
		}
		for i := range vals {
			if vals[i].Null != got[i].Null || !vals[i].Null && Compare(vals[i], got[i]) != 0 {
				t.Fatalf("column %d: got %v want %v", i, got[i], vals[i])
			}
		}
	})
}

func TestTimestampText(t *testing.T) {
	for in, want := range map[string]string{
		"2026-12-24 10:30:00":       "2026-12-24 10:30:00",
		"1999-12-31 23:59:59.5":     "1999-12-31 23:59:59.5",
		"2026-12-24":                "2026-12-24 00:00:00",
		"2026-12-24T10:30:00+05:30": "2026-12-24 05:00:00",
	} {
		v, err := ParseTimestamp(in)
		if err != nil || v.Text() != want {
			t.Errorf("%q -> %q, %v; want %q", in, v.Text(), err, want)
		}
	}
	if _, err := ParseTimestamp("yesterday"); errs.CodeOf(err) != errs.InvalidDatetime {
		t.Errorf("err = %v", err)
	}
}
