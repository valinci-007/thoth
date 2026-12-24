// Package wal holds the write-ahead log: record formats and how each one is
// applied to a page, the log writer and reader, checkpoints and crash
// recovery.
package wal

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"

	"thoth/internal/storage"
)

// LSN is the byte offset of a record in the log stream. The stream starts at
// 1, so 0 means "never logged".
type LSN = uint64

// Type is a WAL record type.
type Type uint8

// Record types. The numbers are part of the on-disk format.
const (
	Begin         Type = 1
	Commit        Type = 2
	Abort         Type = 3
	PageInit      Type = 4
	HeapInsert    Type = 5
	HeapSetXmax   Type = 6
	HeapCompact   Type = 7
	BTreeInsert   Type = 8
	BTreeDelete   Type = 9
	FullPageImage Type = 10
	FileCreate    Type = 11
	FileDrop      Type = 12
	CheckpointRec Type = 13
)

var typeNames = map[Type]string{
	Begin: "BEGIN", Commit: "COMMIT", Abort: "ABORT", PageInit: "PAGE_INIT",
	HeapInsert: "HEAP_INSERT", HeapSetXmax: "HEAP_SET_XMAX", HeapCompact: "HEAP_COMPACT",
	BTreeInsert: "BTREE_INSERT", BTreeDelete: "BTREE_DELETE", FullPageImage: "FULL_PAGE_IMAGE",
	FileCreate: "FILE_CREATE", FileDrop: "FILE_DROP", CheckpointRec: "CHECKPOINT",
}

func (t Type) String() string {
	if s, ok := typeNames[t]; ok {
		return s
	}
	return fmt.Sprintf("TYPE_%d", uint8(t))
}

// moreFlag is the high bit of the type byte. It means "the next record belongs
// to the same atomic group": recovery applies a group only when all of it
// reached the disk. B+tree splits need this, since they change several pages.
const moreFlag = 0x80

// Record is one WAL record. Which fields matter depends on the type.
type Record struct {
	LSN      LSN
	Txid     uint64
	Type     Type
	More     bool // another record of the same atomic group follows
	Page     storage.PageID
	Slot     uint16 // heap slot or B+tree position
	PageType uint8  // PAGE_INIT
	Xmax     uint64 // HEAP_SET_XMAX
	Data     []byte // tuple, entry or full page image

	RedoLSN  LSN      // CHECKPOINT
	NextTxid uint64   // CHECKPOINT
	Active   []uint64 // CHECKPOINT
}

// HeaderLen is the fixed part of a record: total length (4), CRC32 (4),
// LSN (8), txid (8), type (1).
const HeaderLen = 25

// MaxRecordLen bounds a record; anything larger is garbage.
const MaxRecordLen = 1 << 20

var crcTable = crc32.MakeTable(crc32.Castagnoli)

// IsPageRecord reports whether the record changes a page.
func (r *Record) IsPageRecord() bool { return r.Type >= PageInit && r.Type <= FullPageImage }

// EncodedLen is the size of the record on disk.
func (r *Record) EncodedLen() int {
	switch r.Type {
	case Begin, Commit, Abort:
		return HeaderLen
	case PageInit:
		return HeaderLen + 8 + 1
	case HeapInsert, BTreeInsert:
		return HeaderLen + 8 + 2 + len(r.Data)
	case HeapSetXmax:
		return HeaderLen + 8 + 2 + 8
	case BTreeDelete:
		return HeaderLen + 8 + 2
	case HeapCompact, FullPageImage:
		return HeaderLen + 8 + storage.PageSize
	case FileCreate, FileDrop:
		return HeaderLen + 4
	case CheckpointRec:
		return HeaderLen + 8 + 8 + 4 + 8*len(r.Active)
	}
	panic("wal: unknown record type " + r.Type.String())
}

// AppendTo encodes the record (LSN must be set) at the end of dst.
func (r *Record) AppendTo(dst []byte) []byte {
	start := len(dst)
	be := binary.BigEndian
	dst = be.AppendUint32(dst, uint32(r.EncodedLen()))
	dst = be.AppendUint32(dst, 0)
	dst = be.AppendUint64(dst, r.LSN)
	dst = be.AppendUint64(dst, r.Txid)
	t := byte(r.Type)
	if r.More {
		t |= moreFlag
	}
	dst = append(dst, t)
	if r.IsPageRecord() {
		dst = be.AppendUint32(dst, r.Page.File)
		dst = be.AppendUint32(dst, r.Page.Page)
	}
	switch r.Type {
	case PageInit:
		dst = append(dst, r.PageType)
	case HeapInsert, BTreeInsert:
		dst = be.AppendUint16(dst, r.Slot)
		dst = append(dst, r.Data...)
	case HeapSetXmax:
		dst = be.AppendUint16(dst, r.Slot)
		dst = be.AppendUint64(dst, r.Xmax)
	case BTreeDelete:
		dst = be.AppendUint16(dst, r.Slot)
	case HeapCompact, FullPageImage:
		dst = append(dst, r.Data[:storage.PageSize]...)
	case FileCreate, FileDrop:
		dst = be.AppendUint32(dst, r.Page.File)
	case CheckpointRec:
		dst = be.AppendUint64(dst, r.RedoLSN)
		dst = be.AppendUint64(dst, r.NextTxid)
		dst = be.AppendUint32(dst, uint32(len(r.Active)))
		for _, x := range r.Active {
			dst = be.AppendUint64(dst, x)
		}
	}
	be.PutUint32(dst[start+4:], recordCRC(dst[start:]))
	return dst
}

func recordCRC(b []byte) uint32 {
	c := crc32.Update(0, crcTable, b[:4])
	c = crc32.Update(c, crcTable, []byte{0, 0, 0, 0})
	return crc32.Update(c, crcTable, b[8:])
}

// ErrBadRecord marks the end of the usable log: a partial, torn or corrupt
// record.
var ErrBadRecord = errors.New("wal: bad record")

// Decode parses one whole record expected at the given LSN. Data aliases b.
func Decode(b []byte, lsn LSN) (Record, error) {
	var r Record
	be := binary.BigEndian
	if len(b) < HeaderLen || int(be.Uint32(b)) != len(b) {
		return r, ErrBadRecord
	}
	if be.Uint32(b[4:]) != recordCRC(b) || be.Uint64(b[8:]) != lsn {
		return r, ErrBadRecord
	}
	r.LSN = lsn
	r.Txid = be.Uint64(b[16:])
	r.Type = Type(b[24] &^ moreFlag)
	r.More = b[24]&moreFlag != 0
	p := b[HeaderLen:]
	if r.IsPageRecord() {
		if len(p) < 8 {
			return r, ErrBadRecord
		}
		r.Page = storage.PageID{File: be.Uint32(p), Page: be.Uint32(p[4:])}
		p = p[8:]
	}
	need := func(n int) bool { return len(p) >= n }
	switch r.Type {
	case Begin, Commit, Abort:
	case PageInit:
		if !need(1) {
			return r, ErrBadRecord
		}
		r.PageType = p[0]
	case HeapInsert, BTreeInsert:
		if !need(3) {
			return r, ErrBadRecord
		}
		r.Slot, r.Data = be.Uint16(p), p[2:]
	case HeapSetXmax:
		if !need(10) {
			return r, ErrBadRecord
		}
		r.Slot, r.Xmax = be.Uint16(p), be.Uint64(p[2:])
	case BTreeDelete:
		if !need(2) {
			return r, ErrBadRecord
		}
		r.Slot = be.Uint16(p)
	case HeapCompact, FullPageImage:
		if len(p) != storage.PageSize {
			return r, ErrBadRecord
		}
		r.Data = p
	case FileCreate, FileDrop:
		if !need(4) {
			return r, ErrBadRecord
		}
		r.Page.File = be.Uint32(p)
	case CheckpointRec:
		if !need(20) {
			return r, ErrBadRecord
		}
		r.RedoLSN, r.NextTxid = be.Uint64(p), be.Uint64(p[8:])
		n := int(be.Uint32(p[16:]))
		p = p[20:]
		if n < 0 || len(p) != 8*n {
			return r, ErrBadRecord
		}
		for i := 0; i < n; i++ {
			r.Active = append(r.Active, be.Uint64(p[8*i:]))
		}
	default:
		return r, ErrBadRecord
	}
	return r, nil
}

// Apply performs a page record's change on the page bytes. The normal write
// path and crash recovery both go through it, so redo repeats exactly what
// happened. The caller sets the page LSN.
func Apply(r *Record, b []byte) error {
	switch r.Type {
	case PageInit:
		storage.InitPage(b, r.PageType)
		return nil
	case HeapInsert:
		return storage.PutItem(b, int(r.Slot), r.Data)
	case HeapSetXmax:
		t := storage.Item(b, int(r.Slot))
		if len(t) < storage.TupleHeaderSize {
			return fmt.Errorf("wal: HEAP_SET_XMAX on empty slot %d of page %s", r.Slot, r.Page)
		}
		storage.SetTupleXmax(t, r.Xmax)
		return nil
	case HeapCompact, FullPageImage:
		copy(b[:storage.PageSize], r.Data)
		return nil
	case BTreeInsert:
		return storage.InsertItemAt(b, int(r.Slot), r.Data)
	case BTreeDelete:
		return storage.DeleteItemAt(b, int(r.Slot))
	}
	return fmt.Errorf("wal: %s is not a page record", r.Type)
}

// WAL is what the layers above need from the log.
type WAL interface {
	Append(r Record) (LSN, error)
	Flush(lsn LSN) error
	FlushedLSN() LSN
}
