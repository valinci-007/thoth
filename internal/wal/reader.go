package wal

import (
	"encoding/binary"
	"os"
)

// Reader walks the log from a given LSN to its usable end: the first record
// that is missing, partial or fails its CRC.
type Reader struct {
	segs []segment
	cur  int // index in segs of the loaded segment, -1 before the first
	data []byte
	next LSN
}

// NewReader starts at LSN from.
func NewReader(dataDir string, from LSN) (*Reader, error) {
	segs, err := listSegments(Dir(dataDir))
	if err != nil {
		return nil, err
	}
	r := &Reader{segs: segs, cur: -1, next: from}
	for i, s := range segs {
		if s.first <= from {
			r.cur = i
		}
	}
	if r.cur >= 0 {
		return r, r.load()
	}
	return r, nil
}

func (r *Reader) load() (err error) {
	r.data, err = os.ReadFile(r.segs[r.cur].path)
	return err
}

// Pos is the LSN of the next record to read.
func (r *Reader) Pos() LSN { return r.next }

// Next returns the next record, or ok = false at the end of the log. The
// record's Data is valid until the following call.
func (r *Reader) Next() (rec Record, ok bool, err error) {
	if r.cur < 0 {
		return rec, false, nil
	}
	off := r.next - r.segs[r.cur].first
	if off >= uint64(len(r.data)) && r.cur+1 < len(r.segs) && r.segs[r.cur+1].first == r.next {
		r.cur++
		if err := r.load(); err != nil {
			return rec, false, err
		}
		off = 0
	}
	if off+HeaderLen > uint64(len(r.data)) {
		return rec, false, nil
	}
	b := r.data[off:]
	n := binary.BigEndian.Uint32(b)
	if n < HeaderLen || n > MaxRecordLen || uint64(n) > uint64(len(b)) {
		return rec, false, nil
	}
	rec, derr := Decode(b[:n], r.next)
	if derr != nil {
		return rec, false, nil
	}
	r.next += LSN(n)
	return rec, true, nil
}
