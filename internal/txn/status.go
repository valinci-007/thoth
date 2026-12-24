// Package txn holds transactions: ids and their status, snapshots and
// visibility, table locks, waiting for other transactions and deadlock
// detection.
package txn

import (
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"

	"thoth/internal/storage"
)

// Status of a transaction.
type Status uint8

// Transaction statuses (2 bits each on disk).
const (
	InProgress Status = 0
	Committed  Status = 1
	Aborted    Status = 2
)

const (
	perWord   = 16 // statuses in a uint32
	chunkWord = 4096
	perChunk  = perWord * chunkWord // 64K transactions, 16 KB
)

type chunk [chunkWord]atomic.Uint32

// StatusTable keeps 2 bits per transaction id, in memory. Reads take no lock.
type StatusTable struct {
	mu     sync.Mutex // serializes growth
	chunks atomic.Pointer[[]*chunk]
}

// NewStatusTable returns a table in which only the bootstrap transaction is
// committed.
func NewStatusTable() *StatusTable {
	s := &StatusTable{}
	s.chunks.Store(&[]*chunk{})
	s.Set(BootstrapID, Committed)
	return s
}

// Get returns the status of a transaction; unknown ids are in progress.
func (s *StatusTable) Get(id uint64) Status {
	cs := *s.chunks.Load()
	c := id / perChunk
	if c >= uint64(len(cs)) {
		return InProgress
	}
	i := id % perChunk
	return Status(cs[c][i/perWord].Load() >> (2 * (i % perWord)) & 3)
}

// Set records a status.
func (s *StatusTable) Set(id uint64, st Status) {
	c := id / perChunk
	if c >= uint64(len(*s.chunks.Load())) {
		s.mu.Lock()
		cs := *s.chunks.Load()
		if c >= uint64(len(cs)) {
			grown := make([]*chunk, c+1)
			for i := copy(grown, cs); i < len(grown); i++ {
				grown[i] = new(chunk)
			}
			s.chunks.Store(&grown)
		}
		s.mu.Unlock()
	}
	i := id % perChunk
	w := &(*s.chunks.Load())[c][i/perWord]
	shift := 2 * (i % perWord)
	for {
		old := w.Load()
		if w.CompareAndSwap(old, old&^(3<<shift)|uint32(st)<<shift) {
			return
		}
	}
}

// Settle ends recovery: every transaction below next that has no outcome is
// aborted, and ids from next on become unused again. The latter matters
// because data/xact can be newer than the checkpoint recovery started from.
// It may hold the outcome of read-only transactions that never reached the
// log, and their ids are about to be handed out a second time.
func (s *StatusTable) Settle(next uint64) (aborted int) {
	for id := uint64(BootstrapID); id < next; id++ {
		if s.Get(id) == InProgress {
			s.Set(id, Aborted)
			aborted++
		}
	}
	end := uint64(len(*s.chunks.Load())) * perChunk
	for id := next; id < end; id++ {
		if s.Get(id) != InProgress {
			s.Set(id, InProgress)
		}
	}
	return aborted
}

// File layout of data/xact: magic (8), number of chunks (8), chunks, CRC32.
const xactMagic = 0x54484F5458414354 // "THOTXACT"

func xactPath(dir string) string { return filepath.Join(dir, "xact") }

var crcTable = crc32.MakeTable(crc32.Castagnoli)

// Save writes the table to data/xact atomically.
func (s *StatusTable) Save(dir string) error {
	cs := *s.chunks.Load()
	b := make([]byte, 0, 20+len(cs)*chunkWord*4)
	b = binary.BigEndian.AppendUint64(b, xactMagic)
	b = binary.BigEndian.AppendUint64(b, uint64(len(cs)))
	for _, c := range cs {
		for i := range c {
			b = binary.BigEndian.AppendUint32(b, c[i].Load())
		}
	}
	b = binary.BigEndian.AppendUint32(b, crc32.Checksum(b, crcTable))
	return storage.WriteFileAtomic(xactPath(dir), b)
}

// LoadStatusTable reads data/xact. A directory without one is freshly
// initialized.
func LoadStatusTable(dir string) (*StatusTable, error) {
	b, err := os.ReadFile(xactPath(dir))
	if os.IsNotExist(err) {
		return NewStatusTable(), nil
	}
	if err != nil {
		return nil, err
	}
	if len(b) < 20 || binary.BigEndian.Uint64(b) != xactMagic ||
		crc32.Checksum(b[:len(b)-4], crcTable) != binary.BigEndian.Uint32(b[len(b)-4:]) {
		return nil, fmt.Errorf("transaction status file %s is damaged", xactPath(dir))
	}
	n := binary.BigEndian.Uint64(b[8:])
	b = b[16 : len(b)-4]
	if uint64(len(b)) != n*chunkWord*4 {
		return nil, fmt.Errorf("transaction status file %s has the wrong size", xactPath(dir))
	}
	cs := make([]*chunk, n)
	for i := range cs {
		cs[i] = new(chunk)
		for j := range cs[i] {
			cs[i][j].Store(binary.BigEndian.Uint32(b))
			b = b[4:]
		}
	}
	s := &StatusTable{}
	s.chunks.Store(&cs)
	s.Set(BootstrapID, Committed)
	return s, nil
}
