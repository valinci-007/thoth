package wal

import (
	"errors"
	"fmt"
	"os"

	"thoth/internal/storage"
)

// Target is what redo works on.
type Target interface {
	// Redo applies a page record if the page has not seen it yet.
	Redo(r *Record) error
	CreateFile(id uint32) error
	DropFile(id uint32) error
	// Ended records a COMMIT or ABORT.
	Ended(txid uint64, committed bool)
}

// Info is the outcome of recovery.
type Info struct {
	End      LSN    // where the log continues
	NextTxid uint64 // above every transaction id ever logged
	Clean    bool   // nothing had to be redone
	Records  int
}

// Recover brings the data files up to date with the log. The caller has
// loaded the transaction statuses of the checkpoint before; afterwards every
// transaction without a COMMIT counts as aborted.
func Recover(dataDir string, ctl *storage.Control, target Target) (Info, error) {
	info := Info{NextTxid: ctl.NextTxid, End: 1}
	redo := LSN(1)
	if ctl.CheckpointLSN != 0 {
		r, err := NewReader(dataDir, ctl.CheckpointLSN)
		if err != nil {
			return info, err
		}
		rec, ok, err := r.Next()
		if err != nil {
			return info, err
		}
		if !ok || rec.Type != CheckpointRec {
			return info, fmt.Errorf("recovery: no checkpoint record at LSN %d; the log is damaged", ctl.CheckpointLSN)
		}
		redo = rec.RedoLSN
		info.NextTxid = max(info.NextTxid, rec.NextTxid)
		if ctl.CleanShutdown {
			end := r.Pos()
			if _, more, err := r.Next(); err != nil {
				return info, err
			} else if !more {
				info.Clean, info.End = true, end
				return info, truncate(dataDir, end)
			}
		}
	}

	// First pass: find the end of the log. A group of records counts only
	// when all of it is there.
	r, err := NewReader(dataDir, redo)
	if err != nil {
		return info, err
	}
	info.End = redo
	for {
		rec, ok, err := r.Next()
		if err != nil {
			return info, err
		}
		if !ok {
			break
		}
		info.NextTxid = max(info.NextTxid, rec.Txid+1)
		if !rec.More {
			info.End = r.Pos()
		}
	}
	if info.End <= ctl.CheckpointLSN {
		return info, fmt.Errorf("recovery: the log is unreadable before its last checkpoint (LSN %d)", ctl.CheckpointLSN)
	}
	// Cut off the unusable tail and make the rest durable before any page
	// built from it can reach the data files.
	if err := truncate(dataDir, info.End); err != nil {
		return info, err
	}

	// Second pass: redo.
	if r, err = NewReader(dataDir, redo); err != nil {
		return info, err
	}
	for r.Pos() < info.End {
		rec, ok, err := r.Next()
		if err != nil {
			return info, err
		}
		if !ok {
			return info, fmt.Errorf("recovery: the log changed while it was read (LSN %d)", r.Pos())
		}
		info.Records++
		switch rec.Type {
		case Begin, CheckpointRec:
		case Commit, Abort:
			target.Ended(rec.Txid, rec.Type == Commit)
		case FileCreate:
			err = target.CreateFile(rec.Page.File)
		case FileDrop:
			err = target.DropFile(rec.Page.File)
		default:
			err = target.Redo(&rec)
		}
		if err != nil {
			return info, fmt.Errorf("recovery: %s at LSN %d: %w", rec.Type, rec.LSN, err)
		}
	}
	return info, nil
}

// truncate removes everything from LSN end on and fsyncs what stays.
func truncate(dataDir string, end LSN) error {
	dir := Dir(dataDir)
	segs, err := listSegments(dir)
	if err != nil {
		return err
	}
	for i, s := range segs {
		if s.first >= end && i > 0 || s.first > end {
			if err := os.Remove(s.path); err != nil {
				return err
			}
			continue
		}
		f, err := os.OpenFile(s.path, os.O_RDWR, 0o644)
		if err != nil {
			return err
		}
		st, err := f.Stat()
		if err == nil && s.first+LSN(st.Size()) > end {
			err = f.Truncate(int64(end - s.first))
		}
		if err == nil {
			err = f.Sync()
		}
		if err = errors.Join(err, f.Close()); err != nil {
			return err
		}
	}
	return storage.SyncDir(dir)
}
