package buffer

import (
	"encoding/binary"
	"math/rand"
	"sync"
	"testing"

	"thoth/internal/errs"
	"thoth/internal/storage"
)

func newPool(t testing.TB, frames int) *Pool {
	t.Helper()
	d, err := storage.OpenDiskManager(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { d.Close() })
	if err := d.CreateFile(1); err != nil {
		t.Fatal(err)
	}
	return New(d, frames)
}

func fill(b []byte, seed uint64) {
	storage.InitPage(b, storage.PageTypeHeap)
	for i := storage.HeaderSize; i+8 <= storage.PageSize; i += 8 {
		binary.BigEndian.PutUint64(b[i:], seed+uint64(i))
	}
}

func check(b []byte) (uint64, bool) {
	seed := binary.BigEndian.Uint64(b[storage.HeaderSize:]) - storage.HeaderSize
	for i := storage.HeaderSize; i+8 <= storage.PageSize; i += 8 {
		if binary.BigEndian.Uint64(b[i:]) != seed+uint64(i) {
			return 0, false
		}
	}
	return seed, true
}

// Acceptance check for M2: 10x more pages than frames, 8 goroutines.
func TestTenTimesMorePagesThanFrames(t *testing.T) {
	const frames, pages, workers = 64, 640, 8
	p := newPool(t, frames)
	for i := 0; i < pages; i++ {
		pg, err := p.NewPage(1)
		if err != nil {
			t.Fatal(err)
		}
		if pg.ID.Page != uint32(i) {
			t.Fatalf("page %d, want %d", pg.ID.Page, i)
		}
		fill(pg.Data, uint64(i)<<32)
		p.Unpin(pg, true)
	}
	// Each page belongs to one writer (page % workers) and counts its writes.
	var wg sync.WaitGroup
	counts := make([]uint64, pages)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			rng := rand.New(rand.NewSource(int64(w)))
			for step := 0; step < 3000; step++ {
				n := rng.Intn(pages)
				id := storage.PageID{File: 1, Page: uint32(n)}
				if n%workers == w && rng.Intn(2) == 0 {
					pg, err := p.Fetch(id, ModeWrite)
					if err != nil {
						t.Error(err)
						return
					}
					if seed, ok := check(pg.Data); !ok || seed != uint64(n)<<32+counts[n] {
						t.Errorf("page %d: lost update", n)
					}
					counts[n]++
					fill(pg.Data, uint64(n)<<32+counts[n])
					p.Unpin(pg, true)
				} else {
					pg, err := p.Fetch(id, ModeRead)
					if err != nil {
						t.Error(err)
						return
					}
					if seed, ok := check(pg.Data); !ok || seed>>32 != uint64(n) {
						t.Errorf("page %d: torn or wrong page", n)
					}
					p.Unpin(pg, false)
				}
			}
		}()
	}
	wg.Wait()
	if err := p.FlushAll(); err != nil {
		t.Fatal(err)
	}
	if n := p.DirtyPages(); n != 0 {
		t.Fatalf("%d dirty pages after FlushAll", n)
	}
	buf := make([]byte, storage.PageSize)
	for n := 0; n < pages; n++ {
		if err := p.Disk().ReadPage(storage.PageID{File: 1, Page: uint32(n)}, buf); err != nil {
			t.Fatal(err)
		}
		if seed, ok := check(buf); !ok || seed != uint64(n)<<32+counts[n] {
			t.Fatalf("page %d wrong on disk", n)
		}
	}
}

func TestAllPinnedFails(t *testing.T) {
	p := newPool(t, 8)
	var held []*Page
	for i := 0; i < 8; i++ {
		pg, err := p.NewPage(1)
		if err != nil {
			t.Fatal(err)
		}
		held = append(held, pg)
	}
	if _, err := p.NewPage(1); errs.CodeOf(err) != errs.OutOfMemory {
		t.Fatalf("err = %v, want 53200", err)
	}
	for _, pg := range held {
		p.Unpin(pg, false)
	}
	pg, err := p.NewPage(1)
	if err != nil {
		t.Fatal(err)
	}
	p.Unpin(pg, false)
}

func TestClockKeepsHotPage(t *testing.T) {
	p := newPool(t, 8)
	for i := 0; i < 40; i++ {
		pg, _ := p.NewPage(1)
		fill(pg.Data, 1)
		p.Unpin(pg, true)
	}
	hot := storage.PageID{File: 1, Page: 0}
	touch := func(id storage.PageID) {
		pg, err := p.Fetch(id, ModeRead)
		if err != nil {
			t.Fatal(err)
		}
		p.Unpin(pg, false)
	}
	touch(hot)
	misses := 0
	for i := 1; i < 40; i++ {
		touch(storage.PageID{File: 1, Page: uint32(i)})
		before := p.Misses.Load()
		touch(hot)
		misses += int(p.Misses.Load() - before)
	}
	if misses > 2 {
		t.Fatalf("hot page was evicted %d times", misses)
	}
}

func TestDropFile(t *testing.T) {
	p := newPool(t, 8)
	pg, _ := p.NewPage(1)
	fill(pg.Data, 5)
	p.Unpin(pg, true)
	if err := p.DropFile(0, 1); err != nil {
		t.Fatal(err)
	}
	if p.Disk().FileExists(1) || p.DirtyPages() != 0 {
		t.Fatal("file or its pages survived the drop")
	}
	if _, err := p.Fetch(storage.PageID{File: 1}, ModeRead); err == nil {
		t.Fatal("fetch from a dropped file succeeded")
	}
}

func TestCorruptPageReported(t *testing.T) {
	p := newPool(t, 8)
	pg, _ := p.NewPage(1)
	fill(pg.Data, 5)
	p.Unpin(pg, true)
	p.Disk().Faults = tear{}
	if err := p.FlushAll(); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 20; i++ { // push page 0 out
		pg, err := p.NewPage(1)
		if err != nil {
			t.Fatal(err)
		}
		p.Unpin(pg, false)
	}
	for i := 0; i < 2; i++ {
		if _, err := p.Fetch(storage.PageID{File: 1}, ModeRead); err == nil {
			t.Fatal("torn page accepted")
		}
	}
}

type tear struct{}

func (tear) PageWrite(_ storage.PageID, b []byte) ([]byte, bool) {
	c := append([]byte(nil), b...)
	clear(c[storage.PageSize/2:])
	return c, true
}

func (tear) FileSync(uint32) error { return nil }
