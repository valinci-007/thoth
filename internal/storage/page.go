// Package storage holds the on-disk page format, the disk manager and the
// control file. It is the lowest layer of Thoth.
package storage

import (
	"encoding/binary"
	"fmt"
	"hash/crc32"
)

// PageSize is the fixed size of every page in every data file.
const PageSize = 8192

// HeaderSize is the size of the common page header.
const HeaderSize = 24

// Page types (header byte 12).
const (
	PageTypeFree     = 0
	PageTypeHeap     = 1
	PageTypeLeaf     = 2
	PageTypeInternal = 3
	PageTypeMeta     = 4
)

// Header field offsets.
const (
	offLSN       = 0
	offCRC       = 8
	offType      = 12
	offFlags     = 13
	offFreeStart = 14
	offFreeEnd   = 16
	offSlots     = 18
	offSpecial   = 20
)

// PageID addresses a page: a file and a page number inside it.
type PageID struct {
	File uint32
	Page uint32
}

func (p PageID) String() string { return fmt.Sprintf("%d:%d", p.File, p.Page) }

// RecordID addresses a tuple: a page and a slot on it.
type RecordID struct {
	Page PageID
	Slot uint16
}

func (r RecordID) String() string { return fmt.Sprintf("(%d,%d,%d)", r.Page.File, r.Page.Page, r.Slot) }

var crcTable = crc32.MakeTable(crc32.Castagnoli)

// PageLSN returns the LSN of the last WAL record that changed the page.
func PageLSN(b []byte) uint64 { return binary.BigEndian.Uint64(b[offLSN:]) }

// SetPageLSN stores the page LSN.
func SetPageLSN(b []byte, lsn uint64) { binary.BigEndian.PutUint64(b[offLSN:], lsn) }

// PageType returns the page type byte.
func PageType(b []byte) uint8 { return b[offType] }

// SetPageType stores the page type byte.
func SetPageType(b []byte, t uint8) { b[offType] = t }

// Flags returns the flags byte.
func Flags(b []byte) uint8 { return b[offFlags] }

// SetFlags stores the flags byte.
func SetFlags(b []byte, f uint8) { b[offFlags] = f }

// FreeStart is the end of the slot array.
func FreeStart(b []byte) uint16 { return binary.BigEndian.Uint16(b[offFreeStart:]) }

// SetFreeStart stores the end of the slot array.
func SetFreeStart(b []byte, v uint16) { binary.BigEndian.PutUint16(b[offFreeStart:], v) }

// FreeEndInt returns the start of tuple data as an int (PageSize when empty).
func FreeEndInt(b []byte) int {
	v := binary.BigEndian.Uint16(b[offFreeEnd:])
	if v == 0 {
		return PageSize
	}
	return int(v)
}

// SetFreeEndInt stores the start of tuple data (PageSize is stored as 0).
func SetFreeEndInt(b []byte, v int) {
	if v >= PageSize {
		v = 0
	}
	binary.BigEndian.PutUint16(b[offFreeEnd:], uint16(v))
}

// SlotCount returns the number of slots.
func SlotCount(b []byte) uint16 { return binary.BigEndian.Uint16(b[offSlots:]) }

// SetSlotCount stores the number of slots.
func SetSlotCount(b []byte, n uint16) { binary.BigEndian.PutUint16(b[offSlots:], n) }

// Special returns the type-specific header word.
func Special(b []byte) uint32 { return binary.BigEndian.Uint32(b[offSpecial:]) }

// SetSpecial stores the type-specific header word.
func SetSpecial(b []byte, v uint32) { binary.BigEndian.PutUint32(b[offSpecial:], v) }

// InitPage clears a page and gives it an empty header of the given type.
func InitPage(b []byte, typ uint8) {
	clear(b)
	SetPageType(b, typ)
	SetFreeStart(b, HeaderSize)
	SetFreeEndInt(b, PageSize)
}

// ComputeCRC returns the CRC32 of the page with the CRC field taken as 0.
func ComputeCRC(b []byte) uint32 {
	h := crc32.New(crcTable)
	h.Write(b[:offCRC])
	h.Write([]byte{0, 0, 0, 0})
	h.Write(b[offCRC+4:])
	return h.Sum32()
}

// SetCRC stores the page CRC.
func SetCRC(b []byte) { binary.BigEndian.PutUint32(b[offCRC:], ComputeCRC(b)) }

// CheckCRC reports whether the stored CRC matches. An all-zero page (never
// written) is accepted.
func CheckCRC(b []byte) bool {
	stored := binary.BigEndian.Uint32(b[offCRC:])
	if stored == 0 && isZero(b) {
		return true
	}
	return stored == ComputeCRC(b)
}

func isZero(b []byte) bool {
	for _, c := range b {
		if c != 0 {
			return false
		}
	}
	return true
}

// Meta page (page 0 of every file) layout, after the common header.
const (
	metaFileType  = HeaderSize      // 1 byte: 1 heap, 2 index
	metaOwner     = HeaderSize + 4  // 4 bytes: table or index id
	metaPageCount = HeaderSize + 8  // 4 bytes: pages known at last write
	metaRoot      = HeaderSize + 12 // 4 bytes: index root page number
	metaMagic     = HeaderSize + 16 // 4 bytes
	MetaMagic     = 0x54484D54      // "THMT"
)

// File types stored in the meta page.
const (
	FileTypeHeap  = 1
	FileTypeIndex = 2
)

// InitMeta formats b as a meta page.
func InitMeta(b []byte, fileType uint8, owner uint32) {
	InitPage(b, PageTypeMeta)
	b[metaFileType] = fileType
	binary.BigEndian.PutUint32(b[metaOwner:], owner)
	binary.BigEndian.PutUint32(b[metaPageCount:], 1)
	binary.BigEndian.PutUint32(b[metaMagic:], MetaMagic)
}

// MetaFileType returns the file type from a meta page.
func MetaFileType(b []byte) uint8 { return b[metaFileType] }

// MetaOwner returns the owning table or index id.
func MetaOwner(b []byte) uint32 { return binary.BigEndian.Uint32(b[metaOwner:]) }

// MetaPageCount returns the stored page count.
func MetaPageCount(b []byte) uint32 { return binary.BigEndian.Uint32(b[metaPageCount:]) }

// SetMetaPageCount stores the page count.
func SetMetaPageCount(b []byte, n uint32) { binary.BigEndian.PutUint32(b[metaPageCount:], n) }

// MetaRoot returns the index root page number.
func MetaRoot(b []byte) uint32 { return binary.BigEndian.Uint32(b[metaRoot:]) }

// SetMetaRoot stores the index root page number.
func SetMetaRoot(b []byte, n uint32) { binary.BigEndian.PutUint32(b[metaRoot:], n) }

// IsMeta reports whether b looks like a formatted meta page.
func IsMeta(b []byte) bool {
	return PageType(b) == PageTypeMeta && binary.BigEndian.Uint32(b[metaMagic:]) == MetaMagic
}
