package wal

import (
	"log/slog"
	"sync"
	"time"

	"thoth/internal/storage"
)

// CheckpointSource is what a checkpoint needs from the layers above.
type CheckpointSource interface {
	// Freeze calls start at a moment when no transaction is between writing
	// its COMMIT record and being marked committed. Otherwise that record
	// could lie before the redo point while the saved status still says "in
	// progress", and the commit would be lost.
	Freeze(start func()) (nextTxid uint64, active []uint64)
	// FlushPages writes every dirty page and forces the data files.
	FlushPages() error
	// SaveStatus writes data/xact.
	SaveStatus() error
}

// Checkpointer bounds recovery time and lets old log segments go.
type Checkpointer struct {
	w       *Writer
	dataDir string
	src     CheckpointSource
	log     *slog.Logger
	mu      sync.Mutex
}

// NewCheckpointer returns a checkpointer for a log.
func NewCheckpointer(w *Writer, dataDir string, src CheckpointSource, log *slog.Logger) *Checkpointer {
	return &Checkpointer{w: w, dataDir: dataDir, src: src, log: log}
}

// Run takes a checkpoint. clean marks the one at the very end of a clean
// shutdown.
func (c *Checkpointer) Run(clean bool) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	began := time.Now()
	var redo LSN
	next, active := c.src.Freeze(func() { redo = c.w.startCheckpoint() })
	if err := c.src.FlushPages(); err != nil {
		return err
	}
	if err := c.src.SaveStatus(); err != nil {
		return err
	}
	lsn, err := c.w.Append(Record{Type: CheckpointRec, RedoLSN: redo, NextTxid: next, Active: active})
	if err != nil {
		return err
	}
	if err := c.w.Flush(lsn); err != nil {
		return err
	}
	ctl := &storage.Control{Version: storage.FormatVersion, CheckpointLSN: lsn, NextTxid: next, CleanShutdown: clean}
	if err := storage.WriteControl(c.dataDir, ctl); err != nil {
		return err
	}
	c.log.Info("checkpoint", "redo_lsn", redo, "lsn", lsn, "ms", time.Since(began).Milliseconds())
	return c.w.removeBefore(redo)
}

// Loop checkpoints at the interval and whenever enough log has piled up,
// until stop closes.
func (c *Checkpointer) Loop(stop <-chan struct{}, every time.Duration) {
	if every <= 0 {
		every = 24 * time.Hour
	}
	tick := time.NewTicker(every)
	defer tick.Stop()
	for {
		select {
		case <-stop:
			return
		case <-tick.C:
		case <-c.w.CheckpointWanted():
		}
		if err := c.Run(false); err != nil {
			c.log.Error("checkpoint failed", "err", err)
		}
	}
}
