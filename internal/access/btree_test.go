package access

import (
	"bytes"
	"math/rand"
	"slices"
	"strings"
	"sync"
	"testing"

	"thoth/internal/storage"
)

func newTree(t testing.TB, frames int, col *Column) *BTree {
	t.Helper()
	tr, err := CreateBTree(newPool(t, frames), begin(t), 1, 1, 2, col)
	if err != nil {
		t.Fatal(err)
	}
	return tr
}

func rid(n uint32, slot uint16) storage.RecordID {
	return storage.RecordID{Page: storage.PageID{File: 2, Page: n}, Slot: slot}
}

func collect(t testing.TB, it EntryIterator) []string {
	t.Helper()
	var out []string
	for {
		k, r, ok, err := it.Next()
		if err != nil {
			t.Fatal(err)
		}
		if !ok {
			return out
		}
		out = append(out, string(makeEntry(k, r)))
	}
}

// The encoded order equals the value order, for every type.
func FuzzKeyOrder(f *testing.F) {
	for i := int64(0); i < 20; i++ {
		f.Add(i)
	}
	f.Fuzz(func(t *testing.T, seed int64) {
		rng := rand.New(rand.NewSource(seed))
		typ := Type(1 + rng.Intn(5))
		a, b := randomValue(rng, typ), randomValue(rng, typ)
		ka, kb := EncodeKey(a), EncodeKey(b)
		if got, want := bytes.Compare(ka, kb), CompareNullsFirst(a, b); got != want {
			t.Fatalf("%v vs %v: keys compare %d, values %d", a, b, got, want)
		}
		if !bytes.Equal(ka, kb) && (bytes.HasPrefix(ka, kb) || bytes.HasPrefix(kb, ka)) {
			t.Fatalf("%v and %v: one key is a prefix of the other", a, b)
		}
	})
}

// Acceptance check for M8: 100k random operations from 4 goroutines, checked
// against a sorted reference.
func TestBTreeMatchesReference(t *testing.T) {
	for _, tc := range []struct {
		name string
		col  Column
		key  func(*rand.Rand) Value
	}{
		{"int", Column{Type: TypeInt}, func(r *rand.Rand) Value { return Int(int64(r.Intn(5000)) - 2500) }},
		{"varchar", Column{Type: TypeVarchar, Len: 300}, func(r *rand.Rand) Value {
			if r.Intn(50) == 0 {
				return Null(TypeVarchar)
			}
			return Varchar(strings.Repeat(string(rune('a'+r.Intn(26))), 1+r.Intn(300)))
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			tr := newTree(t, 200, &tc.col) // small pool, so pages get evicted too
			const workers, ops = 4, 25_000
			refs := make([]map[string]bool, workers)
			var wg sync.WaitGroup
			for w := 0; w < workers; w++ {
				refs[w] = map[string]bool{}
				wg.Add(1)
				go func() {
					defer wg.Done()
					rng := rand.New(rand.NewSource(int64(w + 1)))
					var mine [][]byte
					for i := 0; i < ops; i++ {
						switch {
						case rng.Intn(20) == 0: // a range scan must come out sorted
							lo, hi := EncodeKey(tc.key(rng)), EncodeKey(tc.key(rng))
							it := tr.Range(lo, true, hi, false)
							var prev []byte
							for n := 0; n < 300; n++ {
								k, r, ok, err := it.Next()
								if err != nil {
									t.Error(err)
									return
								}
								if !ok {
									break
								}
								e := makeEntry(k, r)
								if bytes.Compare(prev, e) >= 0 || bytes.Compare(k, lo) < 0 || bytes.Compare(k, hi) >= 0 {
									t.Error("range scan out of order or out of range")
									return
								}
								prev = e
							}
						case rng.Intn(3) > 0 || len(mine) == 0:
							k, r := EncodeKey(tc.key(rng)), rid(uint32(w), uint16(rng.Intn(60000)))
							if err := tr.Insert(k, r); err != nil {
								t.Error(err)
								return
							}
							e := makeEntry(k, r)
							refs[w][string(e)] = true
							mine = append(mine, e)
						default:
							j := rng.Intn(len(mine))
							k, r := splitEntry(mine[j], 2)
							if err := tr.Delete(k, r); err != nil {
								t.Error(err)
								return
							}
							delete(refs[w], string(mine[j]))
							mine[j] = mine[len(mine)-1]
							mine = mine[:len(mine)-1]
						}
					}
				}()
			}
			wg.Wait()
			var want []string
			for _, r := range refs {
				for e := range r {
					want = append(want, e)
				}
			}
			slices.Sort(want)
			n, err := tr.Check()
			if err != nil {
				t.Fatal(err)
			}
			if got := collect(t, tr.Range(nil, true, nil, true)); n != len(want) || !slices.Equal(got, want) {
				t.Fatalf("tree has %d entries (scan %d), reference %d", n, len(got), len(want))
			}
			// Random ranges with every kind of bound.
			rng := rand.New(rand.NewSource(99))
			for i := 0; i < 300; i++ {
				lo, hi := EncodeKey(tc.key(rng)), EncodeKey(tc.key(rng))
				loInc, hiInc := rng.Intn(2) == 0, rng.Intn(2) == 0
				var exp []string
				for _, e := range want {
					k := []byte(e[:len(e)-ridLen])
					cl, ch := bytes.Compare(k, lo), bytes.Compare(k, hi)
					if (cl > 0 || cl == 0 && loInc) && (ch < 0 || ch == 0 && hiInc) {
						exp = append(exp, e)
					}
				}
				if got := collect(t, tr.Range(lo, loInc, hi, hiInc)); !slices.Equal(got, exp) {
					t.Fatalf("range %x..%x: %d entries, want %d", lo, hi, len(got), len(exp))
				}
			}
		})
	}
}

func TestLongKeysSplit(t *testing.T) {
	col := Column{Type: TypeVarchar, Len: MaxVarchar}
	tr := newTree(t, 200, &col)
	rng := rand.New(rand.NewSource(4))
	want := map[string]bool{}
	for i := 0; i < 2000; i++ {
		n := 1 + rng.Intn(20)
		if rng.Intn(2) == 0 {
			n = MaxVarchar - rng.Intn(30)
		}
		b := bytes.Repeat([]byte{byte('a' + rng.Intn(26))}, n)
		b[rng.Intn(n)] = byte('a' + rng.Intn(26))
		k := EncodeKey(Varchar(string(b)))
		if err := tr.Insert(k, rid(uint32(i), 0)); err != nil {
			t.Fatal(err)
		}
		want[string(makeEntry(k, rid(uint32(i), 0)))] = true
	}
	if n, err := tr.Check(); err != nil || n != len(want) {
		t.Fatalf("%d entries, want %d, err %v", n, len(want), err)
	}
}

func TestBulkLoad(t *testing.T) {
	for _, n := range []int{0, 1, 300, 301, 500, 5_000, 200_000} {
		tr := newTree(t, 500, &Column{Type: TypeInt})
		var entries [][]byte
		for i := 0; i < n; i++ {
			entries = append(entries, makeEntry(EncodeKey(Int(int64(i/3))), rid(uint32(i), 1)))
		}
		if err := tr.Load(entries); err != nil {
			t.Fatal(err)
		}
		if got, err := tr.Check(); err != nil || got != n {
			t.Fatalf("n=%d: %d entries, %v", n, got, err)
		}
		for i := 0; i < 2000; i++ { // the loaded tree takes inserts and deletes
			if err := tr.Insert(EncodeKey(Int(int64(i*7))), rid(uint32(i), 2)); err != nil {
				t.Fatal(err)
			}
		}
		if got, err := tr.Check(); err != nil || got != n+2000 {
			t.Fatalf("n=%d after inserts: %d entries, %v", n, got, err)
		}
		if n > 5000 {
			if got := collect(t, tr.Range(EncodeKey(Int(1000)), true, EncodeKey(Int(1001)), true)); len(got) != 6 && len(got) != 7 {
				t.Fatalf("range found %d", len(got))
			}
		}
	}
}

func TestAscendingInsertsPackPages(t *testing.T) {
	tr := newTree(t, 500, &Column{Type: TypeInt})
	for i := 0; i < 50_000; i++ {
		if err := tr.Insert(EncodeKey(Int(int64(i))), rid(uint32(i), 0)); err != nil {
			t.Fatal(err)
		}
	}
	pages, _ := tr.pool.Disk().NumPages(1)
	if perLeaf := (storage.PageSize - storage.HeaderSize) / (15 + storage.SlotSize); int(pages) > 50_000/perLeaf*11/10 {
		t.Fatalf("%d pages for ascending keys", pages)
	}
	if _, err := tr.Check(); err != nil {
		t.Fatal(err)
	}
}

// Inserting an entry twice keeps one copy, also when its leaf is full.
func TestInsertTwice(t *testing.T) {
	tr := newTree(t, 100, &Column{Type: TypeInt})
	const n = 3000
	for round := 0; round < 2; round++ {
		for i := 0; i < n; i++ {
			if err := tr.Insert(EncodeKey(Int(int64(i))), rid(1, 1)); err != nil {
				t.Fatal(err)
			}
		}
	}
	if got, err := tr.Check(); err != nil || got != n {
		t.Fatalf("%d entries, want %d, err %v", got, n, err)
	}
}
