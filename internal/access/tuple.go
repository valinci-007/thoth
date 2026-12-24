package access

import (
	"encoding/binary"
	"math"

	"thoth/internal/errs"
	"thoth/internal/storage"
)

// Tuple layout: header (xmin, xmax, infomask), null bitmap, then the column
// values in schema order. NULL columns take no bytes.

// EncodeTuple builds the stored form of a row with xmin and xmax zero.
func EncodeTuple(cols []Column, vals []Value) ([]byte, error) {
	size := storage.TupleHeaderSize + (len(cols)+7)/8
	for i := range cols {
		if err := CheckColumn(&cols[i], vals[i]); err != nil {
			return nil, err
		}
		if vals[i].Null {
			continue
		}
		switch cols[i].Type {
		case TypeBool:
			size++
		case TypeVarchar:
			size += 2 + len(vals[i].S)
		default:
			size += 8
		}
	}
	if size > storage.MaxTupleSize {
		return nil, errs.New(errs.ProgramLimit, "row is too large: %d bytes, the limit is %d", size, storage.MaxTupleSize)
	}
	b := make([]byte, storage.TupleHeaderSize+(len(cols)+7)/8, size)
	for i := range cols {
		v := &vals[i]
		if v.Null {
			b[storage.TupleHeaderSize+i/8] |= 1 << (i % 8)
			continue
		}
		switch cols[i].Type {
		case TypeInt, TypeTimestamp:
			b = binary.BigEndian.AppendUint64(b, uint64(v.I))
		case TypeDouble:
			b = binary.BigEndian.AppendUint64(b, math.Float64bits(v.F))
		case TypeBool:
			b = append(b, byte(v.I))
		case TypeVarchar:
			b = binary.BigEndian.AppendUint16(b, uint16(len(v.S)))
			b = append(b, v.S...)
		}
	}
	return b, nil
}

var errBadTuple = errs.New(errs.Corruption, "stored row does not match its table definition")

// DecodeTuple reads the column values into dst, which must have len(cols).
func DecodeTuple(cols []Column, b []byte, dst []Value) error {
	nulls := storage.TupleHeaderSize
	p := nulls + (len(cols)+7)/8
	if len(b) < p {
		return errBadTuple
	}
	for i := range cols {
		typ := cols[i].Type
		if b[nulls+i/8]&(1<<(i%8)) != 0 {
			dst[i] = Value{Type: typ, Null: true}
			continue
		}
		switch typ {
		case TypeInt, TypeTimestamp, TypeDouble:
			if len(b) < p+8 {
				return errBadTuple
			}
			u := binary.BigEndian.Uint64(b[p:])
			if typ == TypeDouble {
				dst[i] = Value{Type: typ, F: math.Float64frombits(u)}
			} else {
				dst[i] = Value{Type: typ, I: int64(u)}
			}
			p += 8
		case TypeBool:
			if len(b) < p+1 {
				return errBadTuple
			}
			dst[i] = Value{Type: typ, I: int64(b[p])}
			p++
		case TypeVarchar:
			if len(b) < p+2 {
				return errBadTuple
			}
			n := int(binary.BigEndian.Uint16(b[p:]))
			p += 2
			if len(b) < p+n {
				return errBadTuple
			}
			dst[i] = Value{Type: typ, S: string(b[p : p+n])}
			p += n
		}
	}
	return nil
}
