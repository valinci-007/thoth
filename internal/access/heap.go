package access

import (
	"sync"
	"sync/atomic"

	"thoth/internal/buffer"
	"thoth/internal/errs"
	"thoth/internal/storage"
	"thoth/internal/txn"
	"thoth/internal/wal"
)

// HeapFile is the table storage contract.
type HeapFile interface {
	Insert(t *txn.Txn, tuple []byte) (storage.RecordID, error)
	MarkDeleted(t *txn.Txn, rid storage.RecordID) error
	Scan(t *txn.Txn) TupleIterator
	Get(t *txn.Txn, rid storage.RecordID) ([]byte, error)
}

// TupleIterator walks the visible tuples of a heap. The tuple bytes are valid
// until the next call.
type TupleIterator interface {
	Next() (rid storage.RecordID, tuple []byte, ok bool, err error)
}

// Heap is a file of slotted pages. Page 0 is the meta page.
type Heap struct {
	pool   *buffer.Pool
	FileID uint32

	loadMu sync.Mutex
	loaded atomic.Bool
	fsm    *freeSpaceMap

	// Stored and dead versions, for the vacuum trigger. Rows is counted when
	// the free-space map is built; Dead starts at 0 with the server.
	Rows, Dead atomic.Int64
	leftover   atomic.Int64 // dead versions the last vacuum had to leave

	// OnDead, if set, is called when the heap has come to need a vacuum.
	OnDead func()
}

// CreateHeap makes a new heap file with its meta page.
func CreateHeap(pool *buffer.Pool, t *txn.Txn, fileID, tableID uint32) (*Heap, error) {
	if err := createFile(pool, t, fileID, storage.FileTypeHeap, tableID, 0); err != nil {
		return nil, err
	}
	return OpenHeap(pool, fileID), nil
}

func createFile(pool *buffer.Pool, t *txn.Txn, fileID uint32, typ uint8, owner, root uint32) error {
	if err := t.LogBegin(); err != nil {
		return err
	}
	if err := pool.CreateFile(t.ID, fileID); err != nil {
		return err
	}
	pg, err := pool.NewPage(fileID)
	if err != nil {
		return err
	}
	defer pool.Unpin(pg, true)
	img := make([]byte, storage.PageSize)
	storage.InitMeta(img, typ, owner)
	storage.SetMetaRoot(img, root)
	return pool.ChangeImages(t.ID, []*buffer.Page{pg}, [][]byte{img})
}

// OpenHeap attaches to an existing heap file. The free-space map is built on
// first use.
func OpenHeap(pool *buffer.Pool, fileID uint32) *Heap {
	return &Heap{pool: pool, FileID: fileID, fsm: newFreeSpaceMap()}
}

// Pages returns the number of pages, the meta page included.
func (h *Heap) Pages() uint32 {
	n, err := h.pool.Disk().NumPages(h.FileID)
	if err != nil {
		return 0
	}
	return n
}

func (h *Heap) pageID(n uint32) storage.PageID { return storage.PageID{File: h.FileID, Page: n} }

// usableFree is what an insert can use on a page: the contiguous gap, plus the
// slot entry it saves when it can reuse a free slot.
func usableFree(b []byte) int {
	if storage.PageType(b) == 0 {
		return storage.PageSize - storage.HeaderSize // allocated, never written
	}
	n := storage.ContiguousFree(b)
	if storage.FreeSlot(b) < int(storage.SlotCount(b)) {
		n += storage.SlotSize
	}
	return n
}

// load rebuilds the free-space map by scanning the page headers.
func (h *Heap) load() error {
	if h.loaded.Load() {
		return nil
	}
	h.loadMu.Lock()
	defer h.loadMu.Unlock()
	if h.loaded.Load() {
		return nil
	}
	rows := int64(0)
	for n, end := uint32(1), h.Pages(); n < end; n++ {
		pg, err := h.pool.Fetch(h.pageID(n), buffer.ModeRead)
		if err != nil {
			return err
		}
		h.fsm.set(n, usableFree(pg.Data))
		for i, c := 0, int(storage.SlotCount(pg.Data)); i < c; i++ {
			if _, l := storage.Slot(pg.Data, i); l > 0 {
				rows++
			}
		}
		h.pool.Unpin(pg, false)
	}
	h.Rows.Add(rows)
	h.loaded.Store(true)
	return nil
}

// Insert stores a new tuple version created by t. It fills in xmin.
func (h *Heap) Insert(t *txn.Txn, tuple []byte) (storage.RecordID, error) {
	var rid storage.RecordID
	if len(tuple) > storage.MaxTupleSize {
		return rid, errs.New(errs.ProgramLimit, "row is too large: %d bytes", len(tuple))
	}
	if err := h.load(); err != nil {
		return rid, err
	}
	if err := t.LogBegin(); err != nil {
		return rid, err
	}
	storage.SetTupleXmin(tuple, t.ID)
	storage.SetTupleXmax(tuple, 0)
	storage.SetTupleInfomask(tuple, 0)
	need := len(tuple) + storage.SlotSize
	for {
		var pg *buffer.Page
		var err error
		if n, ok := h.fsm.find(need); ok {
			pg, err = h.pool.Fetch(h.pageID(n), buffer.ModeWrite)
		} else {
			pg, err = h.pool.NewPage(h.FileID)
		}
		if err != nil {
			return rid, err
		}
		if storage.PageType(pg.Data) == 0 {
			if err := h.pool.Change(pg, wal.Record{Type: wal.PageInit, Txid: t.ID, PageType: storage.PageTypeHeap}); err != nil {
				h.pool.Unpin(pg, false)
				return rid, err
			}
		}
		if free := usableFree(pg.Data); free < need {
			h.fsm.set(pg.ID.Page, free) // another insert was faster
			h.pool.Unpin(pg, false)
			continue
		}
		slot := storage.FreeSlot(pg.Data)
		err = h.pool.Change(pg, wal.Record{Type: wal.HeapInsert, Txid: t.ID, Slot: uint16(slot), Data: tuple})
		rid = storage.RecordID{Page: pg.ID, Slot: uint16(slot)}
		h.fsm.set(pg.ID.Page, usableFree(pg.Data))
		h.pool.Unpin(pg, err == nil)
		if err == nil {
			h.Rows.Add(1)
			h.delta(t).inserted++
		}
		return rid, err
	}
}

// ErrGone is returned when a record id no longer holds the expected tuple.
var ErrGone = errs.New(errs.Internal, "row version no longer exists")

// delta counts what one transaction did to a heap, for the row estimates.
type delta struct{ inserted, deleted int64 }

type deltaKey struct{ h *Heap }

func (h *Heap) delta(t *txn.Txn) *delta {
	if d, ok := t.Local(deltaKey{h}).(*delta); ok {
		return d
	}
	d := &delta{}
	t.SetLocal(deltaKey{h}, d)
	bump := func(n int64) {
		h.Dead.Add(n)
		if h.OnDead != nil && h.NeedsVacuum(true) {
			h.OnDead()
		}
	}
	t.OnCommit(func() { bump(d.deleted) })
	t.OnAbort(func() { bump(d.inserted) })
	return d
}

// MarkDeleted sets xmax on a tuple version that t can see. If another
// transaction got there first, it waits for that one to end: if it committed,
// the first updater wins and this call fails with 40001.
func (h *Heap) MarkDeleted(t *txn.Txn, rid storage.RecordID) error {
	if err := t.LogBegin(); err != nil {
		return err
	}
	for {
		pg, err := h.pool.Fetch(rid.Page, buffer.ModeWrite)
		if err != nil {
			return err
		}
		tup := storage.Item(pg.Data, int(rid.Slot))
		if tup == nil {
			h.pool.Unpin(pg, false)
			return ErrGone
		}
		t.Manager().SetHints(tup)
		xmax := storage.TupleXmax(tup)
		if xmax == 0 || storage.TupleInfomask(tup)&storage.HintXmaxAborted != 0 {
			err := h.pool.Change(pg, wal.Record{Type: wal.HeapSetXmax, Txid: t.ID, Slot: rid.Slot, Xmax: t.ID})
			h.pool.Unpin(pg, false)
			if err == nil {
				h.delta(t).deleted++
			}
			return err
		}
		h.pool.Unpin(pg, false) // never wait with a latch held
		if xmax == t.ID {
			return ErrGone
		}
		if t.Manager().Status(xmax) == txn.Committed {
			return errs.New(errs.SerializationFailure, "could not serialize access due to concurrent update")
		}
		if err := t.WaitFor(xmax); err != nil {
			return err
		}
	}
}

// Get returns a copy of the tuple if it is visible to t, else nil.
func (h *Heap) Get(t *txn.Txn, rid storage.RecordID) ([]byte, error) {
	pg, err := h.pool.Fetch(rid.Page, buffer.ModeRead)
	if err != nil {
		return nil, err
	}
	defer h.pool.Unpin(pg, false)
	tup := storage.Item(pg.Data, int(rid.Slot))
	if tup == nil || !t.Visible(tup) {
		return nil, nil
	}
	return append([]byte(nil), tup...), nil
}

// View calls f with the tuple if it is visible to t. The bytes are valid only
// during the call, and f must not touch other pages.
func (h *Heap) View(t *txn.Txn, rid storage.RecordID, f func(tuple []byte) error) (bool, error) {
	pg, err := h.pool.Fetch(rid.Page, buffer.ModeRead)
	if err != nil {
		return false, err
	}
	defer h.pool.Unpin(pg, false)
	tup := storage.Item(pg.Data, int(rid.Slot))
	if tup == nil || !t.Visible(tup) {
		return false, nil
	}
	return true, f(tup)
}

// FreeSlots reclaims dead tuples on one page and compacts it.
func (h *Heap) FreeSlots(txid uint64, page uint32, slots []uint16) error {
	pg, err := h.pool.Fetch(h.pageID(page), buffer.ModeWrite)
	if err != nil {
		return err
	}
	defer h.pool.Unpin(pg, false)
	img := append([]byte(nil), pg.Data...)
	for _, s := range slots {
		storage.FreeItem(img, int(s))
	}
	storage.Compact(img)
	if err := h.pool.Change(pg, wal.Record{Type: wal.HeapCompact, Txid: txid, Data: img}); err != nil {
		return err
	}
	h.fsm.set(page, usableFree(pg.Data))
	h.Rows.Add(-int64(len(slots)))
	return nil
}

// Scan returns the tuples visible to t in page order.
func (h *Heap) Scan(t *txn.Txn) TupleIterator { return h.ScanAt(t, t.Snapshot()) }

// ScanAt is Scan with an explicit snapshot.
func (h *Heap) ScanAt(t *txn.Txn, snap *txn.Snapshot) TupleIterator {
	return &heapScan{h: h, t: t, snap: snap, next: 1, end: h.Pages()}
}

// heapScan copies one page of visible tuples at a time, so no latch is held
// between calls. Pages added after the scan started hold only versions the
// snapshot cannot see.
type heapScan struct {
	h         *Heap
	t         *txn.Txn
	snap      *txn.Snapshot
	next, end uint32
	buf       []byte
	items     []scanItem
	pos       int
	page      storage.PageID
}

type scanItem struct {
	slot       uint16
	start, end int
}

func (s *heapScan) Next() (storage.RecordID, []byte, bool, error) {
	for s.pos >= len(s.items) {
		if s.next >= s.end {
			return storage.RecordID{}, nil, false, nil
		}
		if err := s.t.Err(); err != nil {
			return storage.RecordID{}, nil, false, err
		}
		pg, err := s.h.pool.Fetch(s.h.pageID(s.next), buffer.ModeRead)
		if err != nil {
			return storage.RecordID{}, nil, false, err
		}
		s.next++
		s.page, s.pos = pg.ID, 0
		s.buf, s.items = s.buf[:0], s.items[:0]
		wantHints := false
		for i, n := 0, int(storage.SlotCount(pg.Data)); i < n; i++ {
			tup := storage.Item(pg.Data, i)
			if tup == nil {
				continue
			}
			visible, hint := s.t.VisibleIn(s.snap, tup)
			wantHints = wantHints || hint
			if !visible {
				continue
			}
			start := len(s.buf)
			s.buf = append(s.buf, tup...)
			s.items = append(s.items, scanItem{uint16(i), start, len(s.buf)})
		}
		s.h.pool.Unpin(pg, false)
		if wantHints {
			if err := s.h.setHints(s.t.Manager(), s.page); err != nil {
				return storage.RecordID{}, nil, false, err
			}
		}
	}
	it := s.items[s.pos]
	s.pos++
	return storage.RecordID{Page: s.page, Slot: it.slot}, s.buf[it.start:it.end], true, nil
}

// setHints stores final transaction statuses on a page, so later scans skip
// the lookups. The page is not marked dirty: hints are not logged, and a
// write caused by hints alone could tear with no full page image to repair it.
func (h *Heap) setHints(m *txn.Manager, id storage.PageID) error {
	pg, err := h.pool.Fetch(id, buffer.ModeWrite)
	if err != nil {
		return err
	}
	for i, n := 0, int(storage.SlotCount(pg.Data)); i < n; i++ {
		if tup := storage.Item(pg.Data, i); tup != nil {
			m.SetHints(tup)
		}
	}
	h.pool.Unpin(pg, false)
	return nil
}

var _ HeapFile = (*Heap)(nil)
