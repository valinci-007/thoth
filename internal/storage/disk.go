package storage

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
)

// ErrCorrupt is returned when a page read from disk fails its CRC check.
var ErrCorrupt = errors.New("storage: page checksum mismatch (corruption)")

// FaultInjector lets tests drop or tear page writes to simulate power loss.
// It is nil in production.
type FaultInjector interface {
	// PageWrite may return a replacement buffer (for example a torn copy) and
	// whether the write should happen at all.
	PageWrite(id PageID, buf []byte) (out []byte, write bool)
	// FileSync is called before a file is forced to disk; an error means the
	// force did not happen.
	FileSync(id uint32) error
}

type diskFile struct {
	f     *os.File
	pages uint32 // pages allocated (may exceed what is on disk)
	mu    sync.Mutex
}

// DiskManager reads and writes 8 KB pages in per-object files under
// <data>/base. Only the buffer pool (and recovery) should call it.
type DiskManager struct {
	dir   string
	mu    sync.Mutex
	files map[uint32]*diskFile

	Faults FaultInjector

	Reads, Writes atomic.Uint64 // pages read and written
}

// OpenDiskManager opens all data files in dataDir/base.
func OpenDiskManager(dataDir string) (*DiskManager, error) {
	dir := filepath.Join(dataDir, "base")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	d := &DiskManager{dir: dir, files: map[uint32]*diskFile{}}
	ents, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	for _, e := range ents {
		id, ok := parseFileName(e.Name())
		if !ok {
			continue
		}
		if _, err := d.open(id, false); err != nil {
			return nil, err
		}
	}
	return d, nil
}

func parseFileName(name string) (uint32, bool) {
	if !strings.HasSuffix(name, ".dat") {
		return 0, false
	}
	n, err := strconv.ParseUint(strings.TrimSuffix(name, ".dat"), 10, 32)
	if err != nil {
		return 0, false
	}
	return uint32(n), true
}

func (d *DiskManager) path(id uint32) string {
	return filepath.Join(d.dir, fmt.Sprintf("%d.dat", id))
}

func (d *DiskManager) open(id uint32, create bool) (*diskFile, error) {
	flag := os.O_RDWR
	if create {
		flag |= os.O_CREATE
	}
	f, err := os.OpenFile(d.path(id), flag, 0o644)
	if err != nil {
		return nil, err
	}
	st, err := f.Stat()
	if err != nil {
		f.Close()
		return nil, err
	}
	df := &diskFile{f: f, pages: uint32(st.Size() / PageSize)}
	d.mu.Lock()
	if old, ok := d.files[id]; ok {
		d.mu.Unlock()
		f.Close()
		return old, nil
	}
	d.files[id] = df
	d.mu.Unlock()
	return df, nil
}

func (d *DiskManager) file(id uint32) (*diskFile, error) {
	d.mu.Lock()
	df := d.files[id]
	d.mu.Unlock()
	if df == nil {
		return nil, fmt.Errorf("storage: file %d does not exist", id)
	}
	return df, nil
}

// CreateFile creates an empty data file. Creating a file that exists is not
// an error (recovery may redo a FILE_CREATE).
func (d *DiskManager) CreateFile(id uint32) error {
	_, err := d.open(id, true)
	return err
}

// FileExists reports whether a data file is open.
func (d *DiskManager) FileExists(id uint32) bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.files[id] != nil
}

// DropFile closes and removes a data file. Dropping a missing file is not an
// error.
func (d *DiskManager) DropFile(id uint32) error {
	d.mu.Lock()
	df := d.files[id]
	delete(d.files, id)
	d.mu.Unlock()
	if df != nil {
		df.f.Close()
	}
	err := os.Remove(d.path(id))
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	return err
}

// FileIDs lists all open data files in ascending order.
func (d *DiskManager) FileIDs() []uint32 {
	d.mu.Lock()
	defer d.mu.Unlock()
	ids := make([]uint32, 0, len(d.files))
	for id := range d.files {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	return ids
}

// NumPages returns how many pages the file has (allocated, not necessarily
// written).
func (d *DiskManager) NumPages(id uint32) (uint32, error) {
	df, err := d.file(id)
	if err != nil {
		return 0, err
	}
	df.mu.Lock()
	defer df.mu.Unlock()
	return df.pages, nil
}

// Allocate reserves the next page number at the end of a file.
func (d *DiskManager) Allocate(id uint32) (uint32, error) {
	df, err := d.file(id)
	if err != nil {
		return 0, err
	}
	df.mu.Lock()
	defer df.mu.Unlock()
	n := df.pages
	df.pages++
	return n, nil
}

// EnsurePages makes sure the file is known to have at least n pages (used by
// recovery when redoing allocations).
func (d *DiskManager) EnsurePages(id uint32, n uint32) error {
	df, err := d.file(id)
	if err != nil {
		return err
	}
	df.mu.Lock()
	if df.pages < n {
		df.pages = n
	}
	df.mu.Unlock()
	return nil
}

// ReadPage reads a page into buf. A page beyond the end of the file reads
// as zeros. A CRC mismatch returns ErrCorrupt (buf still holds the bytes).
func (d *DiskManager) ReadPage(id PageID, buf []byte) error {
	df, err := d.file(id.File)
	if err != nil {
		return err
	}
	d.Reads.Add(1)
	n, err := df.f.ReadAt(buf[:PageSize], int64(id.Page)*PageSize)
	if n < PageSize {
		clear(buf[n:PageSize])
		if n == 0 {
			return nil
		}
	}
	if err != nil && !errors.Is(err, io.EOF) {
		return err
	}
	if !CheckCRC(buf) {
		return fmt.Errorf("%w: page %s", ErrCorrupt, id)
	}
	return nil
}

// WritePage computes the page CRC and writes it.
func (d *DiskManager) WritePage(id PageID, buf []byte) error {
	df, err := d.file(id.File)
	if err != nil {
		return err
	}
	SetCRC(buf)
	out := buf
	if d.Faults != nil {
		var write bool
		out, write = d.Faults.PageWrite(id, buf)
		if !write {
			return nil
		}
	}
	d.Writes.Add(1)
	_, err = df.f.WriteAt(out[:PageSize], int64(id.Page)*PageSize)
	if err != nil {
		return err
	}
	df.mu.Lock()
	if df.pages <= id.Page {
		df.pages = id.Page + 1
	}
	df.mu.Unlock()
	return nil
}

// Sync forces one file to disk.
func (d *DiskManager) Sync(id uint32) error {
	df, err := d.file(id)
	if err != nil {
		return err
	}
	if d.Faults != nil {
		if err := d.Faults.FileSync(id); err != nil {
			return err
		}
	}
	return df.f.Sync()
}

// SyncAll forces every data file to disk.
func (d *DiskManager) SyncAll() error {
	for _, id := range d.FileIDs() {
		if err := d.Sync(id); err != nil && d.FileExists(id) { // it may have been dropped meanwhile
			return err
		}
	}
	return SyncDir(d.dir)
}

// Close closes all files.
func (d *DiskManager) Close() error {
	d.mu.Lock()
	defer d.mu.Unlock()
	var first error
	for id, df := range d.files {
		if err := df.f.Close(); err != nil && first == nil {
			first = err
		}
		delete(d.files, id)
	}
	return first
}

// SyncDir fsyncs a directory so renames and creations inside it are durable.
func SyncDir(dir string) error {
	f, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer f.Close()
	return f.Sync()
}

// WriteFileAtomic writes data to path via a temp file, fsync, rename and a
// directory fsync.
func WriteFileAtomic(path string, data []byte) error {
	tmp := path + ".tmp"
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	if _, err := f.Write(data); err != nil {
		f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmp, path); err != nil {
		return err
	}
	return SyncDir(filepath.Dir(path))
}
