package access

import (
	"thoth/internal/buffer"
	"thoth/internal/storage"
	"thoth/internal/txn"
)

// VacuumIndex is an index that vacuum has to clean along with its table.
type VacuumIndex struct {
	Col  int
	Tree *BTree
}

// Vacuum removes the row versions no snapshot can see, now or later: those
// deleted by a transaction that committed before the horizon, and those whose
// inserter aborted. Freed space is reused by later inserts; the file does not
// shrink. One vacuum per table may run at a time.
//
// Per page it first notes the dead versions, then deletes their index
// entries, and only then frees the slots, so no index entry ever points to a
// reused slot. A dead version stays dead, so the page needs no latch in
// between.
func Vacuum(t *txn.Txn, h *Heap, cols []Column, indexes []VacuumIndex) (removed int, err error) {
	if err := h.load(); err != nil {
		return 0, err
	}
	m := t.Manager()
	vals := make([]Value, len(cols))
	type deadIndexKey struct {
		index int
		key   []byte
		rid   storage.RecordID
	}
	var slots []uint16
	var keys []deadIndexKey
	for n, end := uint32(1), h.Pages(); n < end; n++ {
		if err := t.Err(); err != nil {
			return removed, err
		}
		horizon := m.Horizon()
		slots, keys = slots[:0], keys[:0]
		pg, err := h.pool.Fetch(h.pageID(n), buffer.ModeRead)
		if err != nil {
			return removed, err
		}
		for i, c := 0, int(storage.SlotCount(pg.Data)); i < c && err == nil; i++ {
			tup := storage.Item(pg.Data, i)
			if tup == nil || !dead(m, tup, horizon) {
				continue
			}
			slots = append(slots, uint16(i))
			if len(indexes) == 0 {
				continue
			}
			if err = DecodeTuple(cols, tup, vals); err == nil {
				for x, ix := range indexes {
					keys = append(keys, deadIndexKey{x, EncodeKey(vals[ix.Col]), storage.RecordID{Page: pg.ID, Slot: uint16(i)}})
				}
			}
		}
		h.pool.Unpin(pg, false)
		if err != nil {
			return removed, err
		}
		if len(slots) == 0 {
			continue
		}
		for _, k := range keys {
			if err := indexes[k.index].Tree.Delete(k.key, k.rid); err != nil {
				return removed, err
			}
		}
		if err := h.FreeSlots(0, n, slots); err != nil {
			return removed, err
		}
		removed += len(slots)
	}
	h.Dead.Store(max(0, h.Dead.Load()-int64(removed)))
	h.leftover.Store(h.Dead.Load())
	return removed, nil
}

func dead(m *txn.Manager, tup []byte, horizon uint64) bool {
	if m.Status(storage.TupleXmin(tup)) == txn.Aborted {
		return true
	}
	xmax := storage.TupleXmax(tup)
	return xmax != 0 && xmax < horizon && m.Status(xmax) == txn.Committed
}

// Vacuum trigger: dead versions beyond vacuumMin and vacuumShare of the rows.
const (
	vacuumMin   = 50
	vacuumShare = 5 // 1/5 = 20%
)

// NeedsVacuum reports whether enough dead versions have piled up. With fresh
// set, versions the last vacuum could not remove (an old snapshot still
// needed them) do not count again.
func (h *Heap) NeedsVacuum(fresh bool) bool {
	d := h.Dead.Load()
	if fresh {
		d -= h.leftover.Load()
	}
	return d > vacuumMin && d > h.Rows.Load()/vacuumShare
}
