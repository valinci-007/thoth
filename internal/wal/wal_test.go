package wal

import (
	"bytes"
	"fmt"
	"math/rand"
	"os"
	"sync"
	"testing"

	"thoth/internal/storage"
)

func openTestWriter(t testing.TB, dir string, next LSN) *Writer {
	t.Helper()
	os.MkdirAll(Dir(dir), 0o755)
	w, err := OpenWriter(dir, next, 256<<10, 0)
	if err != nil {
		t.Fatal(err)
	}
	return w
}

func readAll(t testing.TB, dir string, from LSN) ([]Record, LSN) {
	t.Helper()
	r, err := NewReader(dir, from)
	if err != nil {
		t.Fatal(err)
	}
	var out []Record
	for {
		rec, ok, err := r.Next()
		if err != nil {
			t.Fatal(err)
		}
		if !ok {
			return out, r.Pos()
		}
		rec.Data = append([]byte(nil), rec.Data...)
		out = append(out, rec)
	}
}

// Records of random sizes across several segments and reopenings.
func TestAppendReadAcrossSegments(t *testing.T) {
	dir := t.TempDir()
	rng := rand.New(rand.NewSource(3))
	next := LSN(1)
	var want []LSN
	sum := 0
	for round := 0; round < 4; round++ {
		w := openTestWriter(t, dir, next)
		for i := 0; i < 1500; i++ {
			data := make([]byte, 1+rng.Intn(8000))
			rng.Read(data)
			lsn, err := w.Append(Record{Type: HeapInsert, Txid: uint64(len(want)), Data: data})
			if err != nil {
				t.Fatal(err)
			}
			want = append(want, lsn)
			sum += len(data)
			if rng.Intn(100) == 0 {
				if err := w.Flush(lsn); err != nil || w.FlushedLSN() <= lsn {
					t.Fatalf("flush: %v", err)
				}
			}
		}
		if err := w.Flush(want[len(want)-1]); err != nil {
			t.Fatal(err)
		}
		next = w.End()
		w.Close()
	}
	got, end := readAll(t, dir, 1)
	if len(got) != len(want) || end != next {
		t.Fatalf("read %d records to %d, want %d to %d", len(got), end, len(want), next)
	}
	for i, r := range got {
		if r.LSN != want[i] || r.Txid != uint64(i) {
			t.Fatalf("record %d: LSN %d txid %d", i, r.LSN, r.Txid)
		}
		sum -= len(r.Data)
	}
	if sum != 0 {
		t.Fatal("data lost")
	}
	segs, _ := listSegments(Dir(dir))
	if len(segs) < 2 || segs[0].first != 1 {
		t.Fatalf("segments: %+v", segs)
	}
	if mid := want[len(want)/2]; true {
		if part, _ := readAll(t, dir, mid); len(part) != len(want)-len(want)/2 {
			t.Fatalf("reading from the middle gave %d records", len(part))
		}
	}
}

func TestConcurrentCommitsAreDurable(t *testing.T) {
	dir := t.TempDir()
	w := openTestWriter(t, dir, 1)
	var wg sync.WaitGroup
	for g := 0; g < 16; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 50; i++ {
				w.Append(Record{Type: HeapInsert, Txid: uint64(g), Data: make([]byte, 100)})
				lsn, err := w.Append(Record{Type: Commit, Txid: uint64(g)})
				if err == nil {
					err = w.FlushCommit(lsn, 16)
				}
				if err != nil || w.FlushedLSN() <= lsn {
					t.Errorf("commit not durable: %v", err)
				}
			}
		}()
	}
	wg.Wait()
	if n := w.Syncs.Load(); n >= 800 {
		t.Errorf("%d fsyncs for 800 commits: group commit does not batch", n)
	}
	got, _ := readAll(t, dir, 1)
	if len(got) != 1600 {
		t.Fatalf("%d records", len(got))
	}
}

func TestFullPageImageAfterCheckpoint(t *testing.T) {
	w := openTestWriter(t, t.TempDir(), 1)
	page := make([]byte, storage.PageSize)
	storage.InitPage(page, storage.PageTypeHeap)
	change := func() int {
		before := w.End()
		r := Record{Type: HeapInsert, Page: storage.PageID{File: 1, Page: 1}, Slot: storage.SlotCount(page), Data: []byte("x")}
		lsn, err := w.AppendChange(&r, page)
		if err != nil {
			t.Fatal(err)
		}
		Apply(&r, page)
		storage.SetPageLSN(page, lsn)
		return int(w.End() - before)
	}
	if n := change(); n < storage.PageSize {
		t.Fatal("first change to a page older than the log lacks an image")
	}
	if n := change(); n > 100 {
		t.Fatal("second change logged an image again")
	}
	w.startCheckpoint()
	if n := change(); n < storage.PageSize {
		t.Fatal("first change after a checkpoint lacks an image")
	}
}

type fakeTarget struct {
	log    []string
	status map[uint64]bool
}

func (f *fakeTarget) Redo(r *Record) error {
	f.log = append(f.log, fmt.Sprint(r.Type, r.Txid))
	return nil
}
func (f *fakeTarget) CreateFile(id uint32) error { return nil }
func (f *fakeTarget) DropFile(id uint32) error   { return nil }
func (f *fakeTarget) Ended(id uint64, ok bool)   { f.status[id] = ok }

// Damage the log at every kind of place: recovery must stop exactly there,
// never apply half a group, and leave a log that can be continued.
func TestRecoveryStopsAtDamage(t *testing.T) {
	base := t.TempDir()
	w := openTestWriter(t, base, 1)
	img := bytes.Repeat([]byte{1}, storage.PageSize)
	var ends []LSN // usable ends: after each complete unit
	add := func(rs ...Record) {
		if len(rs) == 1 {
			w.Append(rs[0])
		} else {
			w.AppendGroup(rs)
		}
		ends = append(ends, w.End())
	}
	for i := uint64(2); i < 8; i++ {
		add(Record{Type: Begin, Txid: i})
		add(Record{Type: HeapInsert, Txid: i, Data: []byte("row")})
		add(Record{Type: FullPageImage, Txid: i, Data: img}, Record{Type: FullPageImage, Txid: i, Data: img}, Record{Type: BTreeInsert, Txid: i, Data: []byte("sep")})
		add(Record{Type: Commit, Txid: i})
	}
	if err := w.Flush(w.End() - 1); err != nil {
		t.Fatal(err)
	}
	w.Close()
	path := segmentPath(Dir(base), 1)
	whole, _ := os.ReadFile(path)
	rng := rand.New(rand.NewSource(5))
	for trial := 0; trial < 300; trial++ {
		at := rng.Intn(len(whole))
		b := append([]byte(nil), whole...)
		if trial%2 == 0 {
			b = b[:at]
		} else {
			b[at] ^= 0x40
		}
		os.WriteFile(path, b, 0o644)
		want := LSN(1)
		for _, e := range ends {
			if e <= LSN(at)+1 {
				want = e
			}
		}
		ft := &fakeTarget{status: map[uint64]bool{}}
		info, err := Recover(base, &storage.Control{NextTxid: 2}, ft)
		if err != nil {
			t.Fatal(err)
		}
		if info.End != want {
			t.Fatalf("damage at %d: end %d, want %d", at, info.End, want)
		}
		w := openTestWriter(t, base, info.End)
		lsn, _ := w.Append(Record{Type: Begin, Txid: 1000})
		if err := w.Flush(lsn); err != nil {
			t.Fatal(err)
		}
		w.Close()
		recs, _ := readAll(t, base, 1)
		if last := recs[len(recs)-1]; last.Txid != 1000 || last.LSN != want {
			t.Fatalf("the log does not continue at %d", want)
		}
	}
}
