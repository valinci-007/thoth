package access

import (
	"encoding/binary"
	"math"
	"slices"

	"thoth/internal/errs"
	"thoth/internal/storage"
)

// Index keys are encoded so that comparing the bytes orders them like the
// values: a NULL marker byte (0 = NULL, sorts first; 1 = value), then INT and
// TIMESTAMP with the sign bit flipped, DOUBLE in the usual sortable form,
// BOOLEAN as one byte, and VARCHAR as its bytes with a 0x00 terminator. No
// key is a prefix of another.

const (
	keyNull  = 0x00
	keyValue = 0x01
)

// EncodeKey returns the index key of a value.
func EncodeKey(v Value) []byte {
	if v.Null {
		return []byte{keyNull}
	}
	b := make([]byte, 1, 10+len(v.S))
	b[0] = keyValue
	switch v.Type {
	case TypeInt, TypeTimestamp:
		return binary.BigEndian.AppendUint64(b, uint64(v.I)^1<<63)
	case TypeDouble:
		f := v.F
		if f == 0 {
			f = 0 // -0 equals 0
		}
		u := math.Float64bits(f)
		switch {
		case f != f:
			u = 0x7FF8000000000001 | 1<<63 // every NaN, above +Inf
		case u>>63 != 0:
			u = ^u
		default:
			u |= 1 << 63
		}
		return binary.BigEndian.AppendUint64(b, u)
	case TypeBool:
		return append(b, byte(v.I))
	}
	return append(append(b, v.S...), 0)
}

// ridLen is the size of the record id at the end of every index entry: heap
// page number (4) and slot (2). The heap file is implied by the index.
const ridLen = 6

// MaxEntry is the longest index entry a column can produce.
func MaxEntry(c *Column) int {
	switch c.Type {
	case TypeVarchar:
		return 1 + c.Len + 1 + ridLen
	case TypeBool:
		return 2 + ridLen
	}
	return 9 + ridLen
}

func makeEntry(key []byte, rid storage.RecordID) []byte {
	e := make([]byte, 0, len(key)+ridLen+4)
	e = append(e, key...)
	e = binary.BigEndian.AppendUint32(e, rid.Page.Page)
	return binary.BigEndian.AppendUint16(e, rid.Slot)
}

func splitEntry(e []byte, heapFile uint32) ([]byte, storage.RecordID) {
	k, r := e[:len(e)-ridLen], e[len(e)-ridLen:]
	return k, storage.RecordID{
		Page: storage.PageID{File: heapFile, Page: binary.BigEndian.Uint32(r)},
		Slot: binary.BigEndian.Uint16(r[4:]),
	}
}

// afterKey is a bound above every entry with this key and below every entry
// with a larger one.
func afterKey(key []byte) []byte {
	return append(slices.Clip(key), 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF)
}

// TupleKey extracts the index key of one column from a stored tuple.
func TupleKey(cols []Column, col int, tuple []byte) ([]byte, error) {
	vals := make([]Value, len(cols))
	if err := DecodeTuple(cols, tuple, vals); err != nil {
		return nil, err
	}
	return EncodeKey(vals[col]), nil
}

var errBadIndex = errs.New(errs.Corruption, "index page is damaged")
