// Package wire is the codec of Sphinx, Thoth's binary protocol. Server and
// client share it.
//
// Every message is a frame: type (1 byte), payload length (4 bytes,
// big-endian) and payload. A string is a 4-byte length and UTF-8 bytes.
package wire

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
)

// Version is the protocol version both sides must agree on.
const Version = 1

// MaxFrame is the largest allowed payload.
const MaxFrame = 16 << 20

// MaxHello bounds the first frame of a client that has not logged in yet.
const MaxHello = 64 << 10

// Message types.
const (
	Hello    = 'H'
	Welcome  = 'W'
	Query    = 'Q'
	RowDesc  = 'D'
	Row      = 'R'
	Complete = 'C'
	Error    = 'E'
	Ready    = 'Z'
	Ping     = 'P'
	Pong     = 'O'
	Bye      = 'X'
)

// Transaction states carried by Ready.
const (
	StateIdle   = 'I'
	StateInTxn  = 'T'
	StateFailed = 'E'
)

// Frame decoding errors.
var (
	ErrTooLarge  = errors.New("sphinx: frame is larger than allowed")
	ErrMalformed = errors.New("sphinx: malformed message")
)

// ReadFrame reads one frame. buf is reused when it is large enough. Memory
// grows only as bytes arrive, so a false length costs nothing.
func ReadFrame(r io.Reader, buf []byte, maxLen int) (typ byte, payload []byte, err error) {
	var h [5]byte
	if _, err := io.ReadFull(r, h[:]); err != nil {
		return 0, nil, err
	}
	n := binary.BigEndian.Uint32(h[1:])
	if n > uint32(maxLen) {
		return h[0], nil, fmt.Errorf("%w: %d bytes, the limit is %d", ErrTooLarge, n, maxLen)
	}
	const step = 256 << 10
	buf = buf[:0]
	for left := int(n); left > 0; {
		c := min(left, step)
		at := len(buf)
		if cap(buf) < at+c {
			nb := make([]byte, at, max(at+c, min(2*cap(buf), int(n))))
			copy(nb, buf)
			buf = nb
		}
		buf = buf[:at+c]
		if _, err := io.ReadFull(r, buf[at:]); err != nil {
			if err == io.EOF {
				err = io.ErrUnexpectedEOF
			}
			return h[0], nil, err
		}
		left -= c
	}
	return h[0], buf, nil
}

// Builder assembles one frame.
type Builder struct{ b []byte }

// Start begins a frame, discarding the previous one.
func (w *Builder) Start(typ byte) *Builder {
	w.b = append(w.b[:0], typ, 0, 0, 0, 0)
	return w
}

// Byte, Uint16, Uint64 and String append payload fields.
func (w *Builder) Byte(v byte) *Builder     { w.b = append(w.b, v); return w }
func (w *Builder) Uint16(v uint16) *Builder { w.b = binary.BigEndian.AppendUint16(w.b, v); return w }
func (w *Builder) Uint64(v uint64) *Builder { w.b = binary.BigEndian.AppendUint64(w.b, v); return w }
func (w *Builder) String(s string) *Builder {
	w.b = binary.BigEndian.AppendUint32(w.b, uint32(len(s)))
	w.b = append(w.b, s...)
	return w
}

// Finish returns the complete frame. It is valid until the next Start.
func (w *Builder) Finish() []byte {
	binary.BigEndian.PutUint32(w.b[1:], uint32(len(w.b)-5))
	return w.b
}

// Reader takes payload fields apart. After an error every read returns zero
// values; check Err once at the end.
type Reader struct {
	b   []byte
	err error
}

// NewReader reads a payload.
func NewReader(b []byte) *Reader { return &Reader{b: b} }

func (r *Reader) take(n int) []byte {
	if r.err != nil || n < 0 || len(r.b) < n {
		r.err = ErrMalformed
		return nil
	}
	b := r.b[:n]
	r.b = r.b[n:]
	return b
}

// Byte, Uint16, Uint64 and String read payload fields.
func (r *Reader) Byte() byte {
	if b := r.take(1); b != nil {
		return b[0]
	}
	return 0
}
func (r *Reader) Uint16() uint16 {
	if b := r.take(2); b != nil {
		return binary.BigEndian.Uint16(b)
	}
	return 0
}
func (r *Reader) Uint64() uint64 {
	if b := r.take(8); b != nil {
		return binary.BigEndian.Uint64(b)
	}
	return 0
}
func (r *Reader) String() string {
	b := r.take(4)
	if b == nil {
		return ""
	}
	n := binary.BigEndian.Uint32(b)
	if n > MaxFrame {
		r.err = ErrMalformed
		return ""
	}
	return string(r.take(int(n)))
}

// Err reports a short payload; Done also rejects trailing bytes.
func (r *Reader) Err() error { return r.err }
func (r *Reader) Done() error {
	if r.err == nil && len(r.b) != 0 {
		r.err = ErrMalformed
	}
	return r.err
}

// Column is one RowDesc entry.
type Column struct {
	Name string
	Type byte
}

// HelloMsg is the login message.
type HelloMsg struct {
	Version        uint16
	User, Password string
}

// ParseHello decodes a Hello payload. The version comes first so that a newer
// client still gets a clear error.
func ParseHello(b []byte) (HelloMsg, error) {
	r := NewReader(b)
	m := HelloMsg{Version: r.Uint16()}
	if r.Err() == nil && m.Version != Version {
		return m, nil
	}
	m.User, m.Password = r.String(), r.String()
	return m, r.Done()
}

// ParseQuery decodes a Query payload.
func ParseQuery(b []byte) (string, error) {
	r := NewReader(b)
	s := r.String()
	return s, r.Done()
}

// ParseRowDesc decodes a RowDesc payload.
func ParseRowDesc(b []byte) ([]Column, error) {
	r := NewReader(b)
	n := int(r.Uint16())
	var cols []Column
	for i := 0; i < n && r.Err() == nil; i++ {
		cols = append(cols, Column{r.String(), r.Byte()})
	}
	return cols, r.Done()
}

// ParseRow decodes a Row payload with n columns.
func ParseRow(b []byte, n int, each func(i int, null bool, text string)) error {
	r := NewReader(b)
	for i := 0; i < n && r.Err() == nil; i++ {
		switch r.Byte() {
		case 0:
			each(i, false, r.String())
		case 1:
			each(i, true, "")
		default:
			return ErrMalformed
		}
	}
	return r.Done()
}

// ParseError decodes an Error payload.
func ParseError(b []byte) (code, msg string, err error) {
	r := NewReader(b)
	c := r.take(5)
	msg = r.String()
	return string(c), msg, r.Done()
}

// BuildError encodes an Error frame. The code is always 5 bytes.
func BuildError(w *Builder, code, msg string) []byte {
	w.Start(Error)
	for i := 0; i < 5; i++ {
		c := byte('X')
		if i < len(code) {
			c = code[i]
		}
		w.Byte(c)
	}
	return w.String(msg).Finish()
}
