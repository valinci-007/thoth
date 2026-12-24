package storage

import (
	"bytes"
	"math/rand"
	"testing"
)

// Random heap-style puts and frees checked against a map.
func TestSlottedHeapOps(t *testing.T) {
	rng := rand.New(rand.NewSource(7))
	b := make([]byte, PageSize)
	InitPage(b, PageTypeHeap)
	ref := map[int][]byte{}
	for step := 0; step < 20000; step++ {
		if rng.Intn(3) > 0 {
			item := make([]byte, 1+rng.Intn(300))
			rng.Read(item)
			slot := FreeSlot(b)
			need := len(item)
			if slot == int(SlotCount(b)) {
				need += SlotSize
			}
			err := PutItem(b, slot, item)
			if fits := TotalFree(b) >= need; err != nil && fits {
				t.Fatalf("step %d: %v", step, err)
			}
			if err == nil {
				if ref[slot] != nil {
					t.Fatalf("slot %d reused while live", slot)
				}
				ref[slot] = item
			}
		} else {
			for s := range ref {
				FreeItem(b, s)
				delete(ref, s)
				break
			}
		}
		if step%50 == 0 {
			for s := 0; s < int(SlotCount(b)); s++ {
				if !bytes.Equal(Item(b, s), ref[s]) {
					t.Fatalf("step %d slot %d mismatch", step, s)
				}
			}
		}
	}
}

// Random ordered inserts and deletes checked against a slice.
func TestSlottedOrderedOps(t *testing.T) {
	rng := rand.New(rand.NewSource(8))
	b := make([]byte, PageSize)
	InitPage(b, PageTypeLeaf)
	var ref [][]byte
	for step := 0; step < 20000; step++ {
		if rng.Intn(5) > 1 {
			item := make([]byte, 1+rng.Intn(200))
			rng.Read(item)
			pos := rng.Intn(len(ref) + 1)
			fits := TotalFree(b) >= len(item)+SlotSize
			err := InsertItemAt(b, pos, item)
			if (err == nil) != fits {
				t.Fatalf("step %d: err=%v fits=%v", step, err, fits)
			}
			if err == nil {
				ref = append(ref, nil)
				copy(ref[pos+1:], ref[pos:])
				ref[pos] = item
			}
		} else if len(ref) > 0 {
			pos := rng.Intn(len(ref))
			if err := DeleteItemAt(b, pos); err != nil {
				t.Fatal(err)
			}
			ref = append(ref[:pos], ref[pos+1:]...)
		}
		if int(SlotCount(b)) != len(ref) {
			t.Fatalf("count %d want %d", SlotCount(b), len(ref))
		}
		if step%50 == 0 {
			for i := range ref {
				if !bytes.Equal(Item(b, i), ref[i]) {
					t.Fatalf("step %d pos %d mismatch", step, i)
				}
			}
		}
	}
}
