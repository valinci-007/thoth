package access

import (
	"bytes"
	"hash/crc32"
	"slices"

	"thoth/internal/buffer"
	"thoth/internal/storage"
	"thoth/internal/txn"
)

// LockKey serializes unique checks and inserts of one key. The checker holds
// it until its own entry is in the index, but never while it waits for
// another transaction.
func (t *BTree) LockKey(key []byte) int {
	i := t.keyStripe(key)
	t.unique[i].Lock()
	return i
}

func (t *BTree) keyStripe(key []byte) int {
	return int(crc32.ChecksumIEEE(key) % uint32(len(t.unique)))
}

// UnlockKey releases the stripe that LockKey returned.
func (t *BTree) UnlockKey(stripe int) { t.unique[stripe].Unlock() }

// CheckUnique looks at every version with this key, visible or not. It
// returns taken = true if one of them is live, or else the id of an open
// transaction whose outcome decides (0 = none, the key is free). The caller
// holds LockKey.
func CheckUnique(t *txn.Txn, h *Heap, cols []Column, col int, tree *BTree, key []byte) (taken bool, wait uint64, err error) {
	it := tree.Range(key, true, key, true)
	for {
		_, rid, ok, err := it.Next()
		if err != nil || !ok {
			return false, wait, err
		}
		pg, err := h.pool.Fetch(rid.Page, buffer.ModeRead)
		if err != nil {
			return false, 0, err
		}
		live, dep := false, uint64(0)
		if tup := storage.Item(pg.Data, int(rid.Slot)); tup != nil {
			live, dep = liveNow(t, tup)
			if live || dep != 0 {
				// Vacuum may have reused the slot since the entry was read.
				k, kerr := TupleKey(cols, col, tup)
				if kerr != nil {
					err = kerr
				} else if !bytes.Equal(k, key) {
					live, dep = false, 0
				}
			}
		}
		h.pool.Unpin(pg, false)
		if err != nil || live {
			return live, 0, err
		}
		if dep != 0 {
			wait = dep
		}
	}
}

// liveNow judges a version by the current outcome of its transactions, not by
// a snapshot: live for certain, dead for certain (false, 0), or depending on
// the transaction returned.
func liveNow(t *txn.Txn, tup []byte) (live bool, wait uint64) {
	m := t.Manager()
	xmin, xmax := storage.TupleXmin(tup), storage.TupleXmax(tup)
	if xmin != t.ID {
		switch m.Status(xmin) {
		case txn.Aborted:
			return false, 0
		case txn.InProgress:
			if xmax == xmin {
				return false, 0 // gone however that transaction ends
			}
			return false, xmin
		}
	}
	switch {
	case xmax == 0:
		return true, 0
	case xmax == t.ID:
		return false, 0
	}
	switch m.Status(xmax) {
	case txn.Committed:
		return false, 0
	case txn.Aborted:
		return true, 0
	}
	return false, xmax
}

// BuildIndex fills a new index from a heap. The caller holds the table
// exclusively, so no other transaction has changes in flight. Old versions
// are included because snapshots taken earlier may still need them. For a
// unique index it reports a key that two live rows share.
func BuildIndex(t *txn.Txn, h *Heap, cols []Column, col int, tree *BTree, unique bool) (duplicate *Value, err error) {
	type entry struct {
		bytes []byte
		live  bool
	}
	var entries []entry
	vals := make([]Value, len(cols))
	for n, end := uint32(1), h.Pages(); n < end; n++ {
		if err := t.Err(); err != nil {
			return nil, err
		}
		pg, err := h.pool.Fetch(h.pageID(n), buffer.ModeRead)
		if err != nil {
			return nil, err
		}
		for i, c := 0, int(storage.SlotCount(pg.Data)); i < c && err == nil; i++ {
			tup := storage.Item(pg.Data, i)
			if tup == nil || t.Manager().Status(storage.TupleXmin(tup)) == txn.Aborted {
				continue
			}
			if err = DecodeTuple(cols, tup, vals); err != nil {
				break
			}
			live, _ := liveNow(t, tup)
			e := makeEntry(EncodeKey(vals[col]), storage.RecordID{Page: pg.ID, Slot: uint16(i)})
			entries = append(entries, entry{e, live && !vals[col].Null})
		}
		h.pool.Unpin(pg, false)
		if err != nil {
			return nil, err
		}
	}
	slices.SortFunc(entries, func(a, b entry) int { return bytes.Compare(a.bytes, b.bytes) })
	if unique {
		var last []byte
		for _, e := range entries {
			if !e.live {
				continue
			}
			k, rid := splitEntry(e.bytes, h.FileID)
			if last != nil && bytes.Equal(last, k) {
				var dup Value
				_, err := h.View(t, rid, func(tup []byte) error {
					err := DecodeTuple(cols, tup, vals)
					dup = vals[col]
					return err
				})
				return &dup, err
			}
			last = k
		}
	}
	sorted := make([][]byte, len(entries))
	for i, e := range entries {
		sorted[i] = e.bytes
	}
	return nil, tree.Load(sorted)
}
