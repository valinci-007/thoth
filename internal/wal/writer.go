package wal

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"thoth/internal/errs"
	"thoth/internal/storage"
)

// SegmentSize is the size at which the log moves to a new file. A record
// never crosses segments.
const SegmentSize = 16 << 20

// Group commit: with several writers around, a flush waits up to
// groupCommitDelay for more commits to share its fsync, or until
// groupCommitSize of them are waiting.
const (
	groupCommitDelay    = time.Millisecond
	groupCommitSize     = 64
	groupCommitSiblings = 5
)

// Dir is the log directory inside a data directory.
func Dir(dataDir string) string { return filepath.Join(dataDir, "wal") }

// segment is one log file, named by the LSN of its first record.
type segment struct {
	first LSN
	path  string
}

func segmentPath(dir string, first LSN) string {
	return filepath.Join(dir, fmt.Sprintf("%012d.log", first))
}

func listSegments(dir string) ([]segment, error) {
	ents, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	var out []segment
	for _, e := range ents {
		name, ok := strings.CutSuffix(e.Name(), ".log")
		if !ok {
			continue
		}
		if n, err := strconv.ParseUint(name, 10, 64); err == nil {
			out = append(out, segment{n, filepath.Join(dir, e.Name())})
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].first < out[j].first })
	return out, nil
}

// FaultInjector lets tests cut the power: an error from either hook stops the
// write or fsync and fails the log for good.
type FaultInjector interface {
	WALWrite(path string, off int64, b []byte) error
	WALSync(path string) error
}

// Writer appends records to an in-memory buffer and writes them to segment
// files on demand.
type Writer struct {
	dir    string
	limit  int // buffer size in bytes
	Faults FaultInjector

	mu       sync.Mutex // guards the fields down to redo
	buf      []byte
	bufStart LSN
	next     LSN
	segStart LSN   // first LSN of the segment that next falls into
	cuts     []LSN // segment starts inside buf
	redo     LSN   // redo point of the newest checkpoint

	flushMu sync.Mutex // serializes file writes; taken before mu
	spare   []byte
	file    *os.File
	first   LSN // of file

	flushed atomic.Uint64 // every record starting below this is durable
	waiting atomic.Int64  // commits waiting for a flush
	failure atomic.Pointer[error]

	maxSinceCkpt uint64
	wantCkpt     chan struct{}

	Bytes, Syncs atomic.Uint64 // statistics
}

// OpenWriter continues the log at LSN next. Whatever lay beyond it has been
// removed by recovery.
func OpenWriter(dataDir string, next LSN, bufferBytes int, checkpointBytes uint64) (*Writer, error) {
	dir := Dir(dataDir)
	segs, err := listSegments(dir)
	if err != nil {
		return nil, err
	}
	w := &Writer{dir: dir, limit: max(bufferBytes, 256<<10), next: next, bufStart: next, segStart: next, redo: next,
		maxSinceCkpt: checkpointBytes, wantCkpt: make(chan struct{}, 1)}
	w.flushed.Store(next)
	if len(segs) > 0 {
		w.segStart = segs[len(segs)-1].first
	} else {
		w.cuts = []LSN{next}
	}
	return w, nil
}

// ErrFailed wraps the first write or fsync error. Once the log has failed,
// nothing can be made durable, so every later call fails too.
func (w *Writer) fail(err error) error {
	e := error(errs.New(errs.IOError, "write-ahead log failed, restart the server: %v", err))
	if w.failure.CompareAndSwap(nil, &e) {
		return e
	}
	return *w.failure.Load()
}

func (w *Writer) err() error {
	if p := w.failure.Load(); p != nil {
		return *p
	}
	return nil
}

// append adds records as one contiguous run. With page set, rs is one change
// to that page, and a full page image goes in front of it when it is the
// page's first change since the last checkpoint.
func (w *Writer) append(rs []Record, page []byte) ([]LSN, error) {
	if err := w.err(); err != nil {
		return nil, err
	}
	w.mu.Lock()
	for {
		if page != nil && storage.PageLSN(page) < w.redo {
			// Decided under mu: a checkpoint moves redo under it as well.
			img := Record{Type: FullPageImage, Txid: rs[0].Txid, Page: rs[0].Page, Data: page, More: true}
			rs, page = []Record{img, rs[0]}, nil
		}
		size := 0
		for i := range rs {
			size += rs[i].EncodedLen()
		}
		if len(w.buf) == 0 || len(w.buf)+size <= w.limit {
			break
		}
		w.mu.Unlock()
		w.flushMu.Lock()
		err := w.writeOut()
		w.flushMu.Unlock()
		if err != nil {
			return nil, err
		}
		w.mu.Lock()
	}
	lsns := make([]LSN, len(rs))
	for i := range rs {
		r := &rs[i]
		n := LSN(r.EncodedLen())
		if w.next-w.segStart+n > SegmentSize {
			w.segStart = w.next
			w.cuts = append(w.cuts, w.next)
		}
		r.LSN = w.next
		lsns[i] = w.next
		w.buf = r.AppendTo(w.buf)
		w.next += n
		w.Bytes.Add(n)
	}
	due := w.maxSinceCkpt > 0 && w.next-w.redo > w.maxSinceCkpt
	w.mu.Unlock()
	if due {
		select {
		case w.wantCkpt <- struct{}{}:
		default:
		}
	}
	return lsns, nil
}

// Append adds one record and returns its LSN. It is durable only after a
// Flush.
func (w *Writer) Append(r Record) (LSN, error) {
	l, err := w.append([]Record{r}, nil)
	if err != nil {
		return 0, err
	}
	return l[0], nil
}

// AppendChange logs a change to a page whose current content is given,
// preceded by a full page image if this is the page's first change since the
// last checkpoint. The image repairs the page if its next write tears.
func (w *Writer) AppendChange(r *Record, page []byte) (LSN, error) {
	switch r.Type {
	case PageInit, HeapCompact, FullPageImage: // these replace the whole page
		page = nil
	}
	l, err := w.append([]Record{*r}, page)
	if err != nil {
		return 0, err
	}
	return l[len(l)-1], nil
}

// AppendGroup adds records that recovery applies all together or not at all.
func (w *Writer) AppendGroup(rs []Record) ([]LSN, error) {
	for i := range rs {
		rs[i].More = i < len(rs)-1
	}
	return w.append(rs, nil)
}

// writeOut moves the buffer to the segment files, without fsync except for a
// segment that is complete. The caller holds flushMu.
func (w *Writer) writeOut() error {
	if err := w.err(); err != nil {
		return err
	}
	w.mu.Lock()
	b, start, cuts := w.buf, w.bufStart, w.cuts
	w.buf, w.bufStart, w.cuts = w.spare[:0], w.next, nil
	w.mu.Unlock()
	w.spare = b
	if len(b) == 0 {
		return nil
	}
	if w.file == nil && (len(cuts) == 0 || cuts[0] != start) {
		segs, err := listSegments(w.dir)
		if err == nil && len(segs) == 0 {
			err = errors.New("the current segment is missing")
		}
		if err != nil {
			return w.fail(err)
		}
		last := segs[len(segs)-1]
		if w.file, err = os.OpenFile(last.path, os.O_WRONLY, 0o644); err != nil {
			return w.fail(err)
		}
		w.first = last.first
	}
	for len(b) > 0 {
		if len(cuts) > 0 && cuts[0] == start {
			cuts = cuts[1:]
			if err := w.roll(start); err != nil {
				return w.fail(err)
			}
		}
		n := len(b)
		if len(cuts) > 0 {
			n = int(cuts[0] - start)
		}
		off := int64(start - w.first)
		if w.Faults != nil {
			if err := w.Faults.WALWrite(w.file.Name(), off, b[:n]); err != nil {
				return w.fail(err)
			}
		}
		if _, err := w.file.WriteAt(b[:n], off); err != nil {
			return w.fail(err)
		}
		b, start = b[n:], start+LSN(n)
	}
	return nil
}

func (w *Writer) roll(first LSN) error {
	if w.file != nil {
		if err := w.sync(); err != nil {
			return err
		}
		if err := w.file.Close(); err != nil {
			return err
		}
	}
	f, err := os.OpenFile(segmentPath(w.dir, first), os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	w.file, w.first = f, first
	return storage.SyncDir(w.dir)
}

func (w *Writer) sync() error {
	if w.Faults != nil {
		if err := w.Faults.WALSync(w.file.Name()); err != nil {
			return err
		}
	}
	w.Syncs.Add(1)
	return w.file.Sync()
}

// FlushedLSN returns the durable end of the log: every record that starts
// before it is on disk.
func (w *Writer) FlushedLSN() LSN { return w.flushed.Load() }

// Flush makes the record at lsn, and all before it, durable.
func (w *Writer) Flush(lsn LSN) error {
	// A failed log must also stop page writes whose records are durable: the
	// pages may carry hints about a commit whose outcome is unknown.
	if err := w.err(); err != nil {
		return err
	}
	if lsn == 0 || w.flushed.Load() > lsn {
		return nil
	}
	return w.flush(lsn, false)
}

// FlushCommit is Flush for a COMMIT record; active is the number of
// transactions in progress.
func (w *Writer) FlushCommit(lsn LSN, active int) error {
	w.waiting.Add(1)
	defer w.waiting.Add(-1)
	return w.flush(lsn, active >= groupCommitSiblings)
}

func (w *Writer) flush(lsn LSN, gather bool) error {
	// Whoever gets flushMu writes for everybody who appended before; the
	// others find their record durable when their turn comes.
	w.flushMu.Lock()
	defer w.flushMu.Unlock()
	if w.flushed.Load() > lsn {
		return nil
	}
	if gather && w.waiting.Load() < groupCommitSize {
		time.Sleep(groupCommitDelay)
	}
	if err := w.writeOut(); err != nil {
		return err
	}
	end := w.bufStartLocked()
	if w.file != nil {
		if err := w.sync(); err != nil {
			return w.fail(err)
		}
	}
	w.flushed.Store(end)
	if end <= lsn {
		return errs.New(errs.Internal, "flush to LSN %d beyond the end of the log %d", lsn, end)
	}
	return nil
}

// bufStartLocked is the end of what writeOut has written.
func (w *Writer) bufStartLocked() LSN {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.bufStart
}

// End is the LSN the next record will get.
func (w *Writer) End() LSN {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.next
}

// startCheckpoint moves the redo point to the end of the log. From here on
// the first change to any older page logs a full image.
func (w *Writer) startCheckpoint() LSN {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.redo = w.next
	return w.redo
}

// removeBefore deletes segments that end before the redo point.
func (w *Writer) removeBefore(redo LSN) error {
	segs, err := listSegments(w.dir)
	if err != nil {
		return err
	}
	for i := 0; i+1 < len(segs) && segs[i+1].first <= redo; i++ {
		if err := os.Remove(segs[i].path); err != nil {
			return err
		}
	}
	return nil
}

// CheckpointWanted signals that checkpoint_wal_mb of log has been written
// since the last checkpoint.
func (w *Writer) CheckpointWanted() <-chan struct{} { return w.wantCkpt }

// Close closes the current segment without flushing.
func (w *Writer) Close() error {
	w.flushMu.Lock()
	defer w.flushMu.Unlock()
	w.fail(os.ErrClosed)
	if w.file == nil {
		return nil
	}
	return w.file.Close()
}

var _ WAL = (*Writer)(nil)
