// Package buffer is the buffer pool: the only component that reads or writes
// data file pages. Everyone else asks it for pages.
package buffer

import (
	"errors"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"thoth/internal/errs"
	"thoth/internal/storage"
	"thoth/internal/wal"
)

// Mode is how a page is latched.
type Mode uint8

// Latch modes.
const (
	ModeRead Mode = iota
	ModeWrite
)

// Page is a pinned and latched page. It is valid until Unpin.
type Page struct {
	ID   storage.PageID
	Data []byte
	f    *frame
	mode Mode
}

// BufferPool is the contract the access methods rely on.
type BufferPool interface {
	Fetch(id storage.PageID, mode Mode) (*Page, error) // pins + latches
	Unpin(p *Page, dirty bool)
	NewPage(fileID uint32) (*Page, error)
	FlushAll() error
}

// Log is the part of the WAL the pool uses. AppendChange logs a change to a
// page whose current bytes are given, adding a full page image first when
// this is the page's first change since the last checkpoint. AppendGroup logs
// several records that recovery applies all together or not at all.
type Log interface {
	wal.WAL
	AppendChange(r *wal.Record, page []byte) (wal.LSN, error)
	AppendGroup(rs []wal.Record) ([]wal.LSN, error)
}

type frame struct {
	id      storage.PageID
	mapped  bool // in the page table (guarded by Pool.mu)
	pins    int  // guarded by Pool.mu
	ref     bool // CLOCK second-chance bit, guarded by Pool.mu
	dirty   atomic.Bool
	latch   sync.RWMutex
	data    []byte
	recLSN  wal.LSN // first change since the last flush (guarded by latch)
	lastTxn uint64  // transaction that last dirtied it (guarded by latch)
	loadErr error   // set while the write latch is held by the loader

	readView, writeView Page // handed out by Fetch, so fetching never allocates
}

// Pool is a fixed array of frames with CLOCK replacement.
type Pool struct {
	disk *storage.DiskManager
	log  Log // nil before the WAL exists (thoth init, unit tests)

	mu     sync.Mutex
	table  map[storage.PageID]*frame
	frames []frame
	hand   int

	Hits, Misses atomic.Uint64
}

// New creates a pool with the given number of frames.
func New(disk *storage.DiskManager, frames int) *Pool {
	if frames < 8 {
		frames = 8
	}
	p := &Pool{disk: disk, table: make(map[storage.PageID]*frame, frames), frames: make([]frame, frames)}
	mem := make([]byte, frames*storage.PageSize)
	for i := range p.frames {
		f := &p.frames[i]
		f.data = mem[i*storage.PageSize : (i+1)*storage.PageSize : (i+1)*storage.PageSize]
		f.readView = Page{Data: f.data, f: f, mode: ModeRead}
		f.writeView = Page{Data: f.data, f: f, mode: ModeWrite}
	}
	return p
}

// SetLog attaches the write-ahead log. Call before the pool is shared.
func (p *Pool) SetLog(l Log) { p.log = l }

// Disk exposes the disk manager for file-level operations and statistics.
func (p *Pool) Disk() *storage.DiskManager { return p.disk }

// Fetch pins the page and takes its latch.
func (p *Pool) Fetch(id storage.PageID, mode Mode) (*Page, error) { return p.fetch(id, mode, true) }

// NewPage allocates a page at the end of the file and returns it zeroed, with
// the write latch held.
func (p *Pool) NewPage(fileID uint32) (*Page, error) {
	n, err := p.disk.Allocate(fileID)
	if err != nil {
		return nil, err
	}
	return p.fetch(storage.PageID{File: fileID, Page: n}, ModeWrite, false)
}

func (p *Pool) fetch(id storage.PageID, mode Mode, read bool) (*Page, error) {
	p.mu.Lock()
	for {
		if f := p.table[id]; f != nil {
			f.pins++
			f.ref = true
			p.mu.Unlock()
			p.Hits.Add(1)
			f.lock(mode) // waits here while another goroutine is loading it
			if err := f.loadErr; err != nil {
				f.unlock(mode)
				p.unpin(f)
				return nil, err
			}
			return f.view(mode), nil
		}
		f, err := p.victim()
		if err != nil {
			p.mu.Unlock()
			return nil, err
		}
		if p.table[id] != nil {
			continue // somebody loaded it while victim() was writing a page out
		}
		f.id, f.mapped, f.pins, f.ref, f.loadErr = id, true, 1, true, nil
		f.recLSN, f.lastTxn = 0, 0
		f.readView.ID, f.writeView.ID = id, id
		f.latch.Lock() // free: the frame had no pins
		p.table[id] = f
		p.mu.Unlock()
		p.Misses.Add(1)

		if read {
			err = p.disk.ReadPage(id, f.data)
		} else {
			clear(f.data)
		}
		if err != nil {
			f.loadErr = err
			p.mu.Lock()
			delete(p.table, id)
			f.mapped = false
			p.mu.Unlock()
			f.latch.Unlock()
			p.unpin(f)
			return nil, err
		}
		if mode == ModeRead {
			f.latch.Unlock()
			f.latch.RLock()
		}
		return f.view(mode), nil
	}
}

func (f *frame) lock(m Mode) {
	if m == ModeWrite {
		f.latch.Lock()
	} else {
		f.latch.RLock()
	}
}

func (f *frame) unlock(m Mode) {
	if m == ModeWrite {
		f.latch.Unlock()
	} else {
		f.latch.RUnlock()
	}
}

func (f *frame) view(m Mode) *Page {
	if m == ModeWrite {
		return &f.writeView
	}
	return &f.readView
}

func (p *Pool) unpin(f *frame) {
	p.mu.Lock()
	f.pins--
	p.mu.Unlock()
}

// victim returns an unmapped, unpinned frame. It is called with mu held and
// returns with mu held, but may release it to write a dirty page out.
func (p *Pool) victim() (*frame, error) {
	for attempt := 0; ; attempt++ {
		for i := 0; i < 2*len(p.frames)+1; i++ {
			f := &p.frames[p.hand]
			p.hand = (p.hand + 1) % len(p.frames)
			if f.pins > 0 {
				continue
			}
			if !f.mapped {
				return f, nil
			}
			if f.ref {
				f.ref = false
				continue
			}
			if f.dirty.Load() {
				f.pins++
				p.mu.Unlock()
				f.latch.RLock()
				err := p.flushFrame(f)
				f.latch.RUnlock()
				p.mu.Lock()
				f.pins--
				if err != nil {
					return nil, err
				}
				if f.pins > 0 || f.dirty.Load() || !f.mapped {
					continue // it became busy again meanwhile
				}
			}
			delete(p.table, f.id)
			f.mapped = false
			return f, nil
		}
		// Pins last microseconds, so give a tiny pool a moment before failing.
		if attempt >= 50 {
			return nil, errs.New(errs.OutOfMemory, "buffer pool exhausted: every page is in use")
		}
		p.mu.Unlock()
		time.Sleep(time.Millisecond)
		p.mu.Lock()
	}
}

// flushFrame writes a dirty frame out, the log first. The caller holds a pin
// and at least the read latch, so the bytes cannot change underneath. The
// dirty flag is cleared only after the write, so a checkpoint never overlooks
// a page whose write is still in flight.
func (p *Pool) flushFrame(f *frame) error {
	if !f.dirty.Load() {
		return nil
	}
	if p.log != nil {
		if err := p.log.Flush(storage.PageLSN(f.data)); err != nil {
			return err
		}
	}
	var out [storage.PageSize]byte // WritePage stores the CRC; readers share f.data
	copy(out[:], f.data)
	if err := p.disk.WritePage(f.id, out[:]); err != nil {
		return err
	}
	f.dirty.Store(false)
	return nil
}

// Unpin releases the latch and the pin.
func (p *Pool) Unpin(pg *Page, dirty bool) {
	f := pg.f
	if dirty {
		if pg.mode != ModeWrite {
			panic("buffer: page dirtied under a read latch")
		}
		f.dirty.Store(true)
	}
	f.unlock(pg.mode)
	p.unpin(f)
}

// Change logs a page change, applies it and stamps the page LSN. The page
// must be write-latched. The page is marked dirty before the record is
// appended: a checkpoint that starts in between must not miss it.
func (p *Pool) Change(pg *Page, r wal.Record) error {
	r.Page = pg.ID
	f := pg.f
	wasDirty := f.dirty.Swap(true)
	var lsn wal.LSN
	if p.log != nil {
		var err error
		if lsn, err = p.log.AppendChange(&r, pg.Data); err != nil {
			return err
		}
	}
	if err := wal.Apply(&r, pg.Data); err != nil {
		panic("buffer: logged change does not apply: " + err.Error())
	}
	p.stamp(f, lsn, r.Txid, wasDirty)
	return nil
}

func (p *Pool) stamp(f *frame, lsn wal.LSN, txid uint64, wasDirty bool) {
	storage.SetPageLSN(f.data, lsn)
	if !wasDirty || f.recLSN == 0 {
		f.recLSN = lsn
	}
	f.lastTxn = txid
}

// ChangeImages replaces the contents of several write-latched pages in one
// atomic step, logged as a group of full page images.
func (p *Pool) ChangeImages(txid uint64, pages []*Page, images [][]byte) error {
	dirty := make([]bool, len(pages))
	for i, pg := range pages {
		dirty[i] = pg.f.dirty.Swap(true)
	}
	lsns := make([]wal.LSN, len(pages))
	if p.log != nil {
		rs := make([]wal.Record, len(pages))
		for i, pg := range pages {
			rs[i] = wal.Record{Type: wal.FullPageImage, Txid: txid, Page: pg.ID, Data: images[i]}
		}
		var err error
		if lsns, err = p.log.AppendGroup(rs); err != nil {
			return err
		}
	}
	for i, pg := range pages {
		copy(pg.Data, images[i])
		p.stamp(pg.f, lsns[i], txid, dirty[i])
	}
	return nil
}

// FlushAll writes every dirty page, in file order. Pages dirtied after the
// call started may or may not be included.
func (p *Pool) FlushAll() error {
	type item struct {
		f  *frame
		id storage.PageID
	}
	var list []item
	p.mu.Lock()
	for i := range p.frames {
		if f := &p.frames[i]; f.mapped && f.dirty.Load() {
			list = append(list, item{f, f.id})
		}
	}
	p.mu.Unlock()
	sort.Slice(list, func(i, j int) bool {
		a, b := list[i].id, list[j].id
		return a.File < b.File || a.File == b.File && a.Page < b.Page
	})
	for _, it := range list {
		p.mu.Lock()
		if !it.f.mapped || it.f.id != it.id {
			p.mu.Unlock() // evicted meanwhile, so already written
			continue
		}
		it.f.pins++
		p.mu.Unlock()
		it.f.latch.RLock()
		err := p.flushFrame(it.f)
		it.f.latch.RUnlock()
		p.unpin(it.f)
		if err != nil {
			return err
		}
	}
	return nil
}

// CreateFile logs and creates a data file.
func (p *Pool) CreateFile(txid uint64, fileID uint32) error {
	if p.log != nil {
		if _, err := p.log.Append(wal.Record{Type: wal.FileCreate, Txid: txid, Page: storage.PageID{File: fileID}}); err != nil {
			return err
		}
	}
	return p.disk.CreateFile(fileID)
}

// DropFile logs the removal, forgets the file's pages without writing them
// and deletes the file. No one may fetch pages of the file any more.
func (p *Pool) DropFile(txid uint64, fileID uint32) error {
	if p.log != nil {
		lsn, err := p.log.Append(wal.Record{Type: wal.FileDrop, Txid: txid, Page: storage.PageID{File: fileID}})
		if err != nil {
			return err
		}
		if err := p.log.Flush(lsn); err != nil {
			return err
		}
	}
	return p.ForgetFile(fileID)
}

// ForgetFile discards the file's pages and deletes it without logging
// (recovery uses it to redo a FILE_DROP).
func (p *Pool) ForgetFile(fileID uint32) error {
	for {
		busy := false
		p.mu.Lock()
		for i := range p.frames {
			f := &p.frames[i]
			if !f.mapped || f.id.File != fileID {
				continue
			}
			if f.pins > 0 { // the checkpointer or an eviction is writing it
				busy = true
				continue
			}
			f.dirty.Store(false)
			delete(p.table, f.id)
			f.mapped = false
		}
		p.mu.Unlock()
		if !busy {
			return p.disk.DropFile(fileID)
		}
		time.Sleep(time.Millisecond)
	}
}

// Redo applies a logged page change during recovery, unless the page already
// contains it. A torn page is acceptable when the record replaces it whole.
func (p *Pool) Redo(r *wal.Record) error {
	if !p.disk.FileExists(r.Page.File) {
		// The file was dropped later in the log; its FILE_DROP follows.
		if err := p.disk.CreateFile(r.Page.File); err != nil {
			return err
		}
	}
	if err := p.disk.EnsurePages(r.Page.File, r.Page.Page+1); err != nil {
		return err
	}
	pg, err := p.fetch(r.Page, ModeWrite, true)
	if errors.Is(err, storage.ErrCorrupt) {
		switch r.Type {
		case wal.FullPageImage, wal.HeapCompact, wal.PageInit:
			pg, err = p.fetch(r.Page, ModeWrite, false)
		}
	}
	if err != nil {
		return err
	}
	if storage.PageLSN(pg.Data) >= r.LSN {
		p.Unpin(pg, false)
		return nil
	}
	err = wal.Apply(r, pg.Data)
	storage.SetPageLSN(pg.Data, r.LSN)
	p.Unpin(pg, true)
	return err
}

// DirtyPages counts dirty frames.
func (p *Pool) DirtyPages() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	n := 0
	for i := range p.frames {
		if p.frames[i].mapped && p.frames[i].dirty.Load() {
			n++
		}
	}
	return n
}

// Size is the number of frames.
func (p *Pool) Size() int { return len(p.frames) }

var _ BufferPool = (*Pool)(nil)
