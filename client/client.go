// Package client is a small Go client for Thoth's Sphinx protocol.
//
//	conn, err := client.Dial("127.0.0.1:5433", "thoth", "thoth")
//	results, err := conn.Query("SELECT 1; SELECT 2")
package client

import (
	"bufio"
	"errors"
	"fmt"
	"net"
	"sync"
	"time"

	"thoth/internal/wire"
)

// Column type ids.
const (
	TypeInt       = 1
	TypeDouble    = 2
	TypeBoolean   = 3
	TypeVarchar   = 4
	TypeTimestamp = 5
)

// Column describes one result column.
type Column struct {
	Name string
	Type byte
}

// Value is one field: its text form, or NULL.
type Value struct {
	Text string
	Null bool
}

func (v Value) String() string {
	if v.Null {
		return "NULL"
	}
	return v.Text
}

// Result is the outcome of one statement. Columns is nil when the statement
// returns no rows.
type Result struct {
	Columns []Column
	Rows    [][]Value
	Tag     string // e.g. "SELECT 10", "INSERT 3"
}

// Error is an error reported by the server.
type Error struct{ Code, Message string }

func (e *Error) Error() string { return e.Code + ": " + e.Message }

// Conn is one connection. It runs one Query at a time; calls from several
// goroutines take turns.
type Conn struct {
	mu        sync.Mutex
	c         net.Conn
	r         *bufio.Reader
	w         wire.Builder
	buf       []byte
	state     byte
	broken    error
	ServerVer string
	SessionID uint64
}

// Dial connects and logs in.
func Dial(addr, user, password string) (*Conn, error) {
	nc, err := net.DialTimeout("tcp", addr, 10*time.Second)
	if err != nil {
		return nil, err
	}
	c := &Conn{c: nc, r: bufio.NewReaderSize(nc, 64<<10)}
	nc.SetDeadline(time.Now().Add(30 * time.Second))
	err = c.login(user, password)
	nc.SetDeadline(time.Time{})
	if err != nil {
		nc.Close()
		return nil, err
	}
	return c, nil
}

func (c *Conn) login(user, password string) error {
	if _, err := c.c.Write(c.w.Start(wire.Hello).Uint16(wire.Version).String(user).String(password).Finish()); err != nil {
		return err
	}
	typ, p, err := c.read()
	if err != nil {
		return err
	}
	if typ != wire.Welcome {
		return fmt.Errorf("sphinx: unexpected message %q during login", typ)
	}
	r := wire.NewReader(p)
	c.ServerVer, c.SessionID = r.String(), r.Uint64()
	if err := r.Done(); err != nil {
		return err
	}
	if typ, p, err = c.read(); err != nil {
		return err
	}
	return c.ready(typ, p)
}

// read returns the next message; an Error message becomes a Go error.
func (c *Conn) read() (byte, []byte, error) {
	typ, p, err := wire.ReadFrame(c.r, c.buf, wire.MaxFrame+1024)
	if err != nil {
		return 0, nil, err
	}
	c.buf = p
	if typ == wire.Error {
		code, msg, err := wire.ParseError(p)
		if err != nil {
			return 0, nil, err
		}
		return typ, nil, &Error{code, msg}
	}
	return typ, p, nil
}

func (c *Conn) ready(typ byte, p []byte) error {
	if typ != wire.Ready || len(p) != 1 {
		return fmt.Errorf("sphinx: expected Ready, got %q", typ)
	}
	c.state = p[0]
	return nil
}

// Query runs one or more statements. When a statement fails, the results of
// those before it are returned with the error, which is an *Error.
func (c *Conn) Query(sql string) ([]Result, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.broken != nil {
		return nil, c.broken
	}
	if len(sql)+4 > wire.MaxFrame {
		return nil, fmt.Errorf("sphinx: query is longer than %d bytes", wire.MaxFrame-4)
	}
	if _, err := c.c.Write(c.w.Start(wire.Query).String(sql).Finish()); err != nil {
		return nil, c.fail(err)
	}
	var out []Result
	var cur Result
	var failed error
	for {
		typ, p, err := c.read()
		var se *Error
		if errors.As(err, &se) {
			failed = se
			if se.Code == "08P01" || se.Code == "57P01" { // the server closes after these
				return out, c.fail(se)
			}
			continue
		}
		if err != nil {
			return out, c.fail(err)
		}
		switch typ {
		case wire.RowDesc:
			cols, err := wire.ParseRowDesc(p)
			if err != nil {
				return out, c.fail(err)
			}
			cur.Columns = make([]Column, len(cols))
			for i, x := range cols {
				cur.Columns[i] = Column(x)
			}
		case wire.Row:
			row := make([]Value, len(cur.Columns))
			if err := wire.ParseRow(p, len(row), func(i int, null bool, s string) { row[i] = Value{s, null} }); err != nil {
				return out, c.fail(err)
			}
			cur.Rows = append(cur.Rows, row)
		case wire.Complete:
			r := wire.NewReader(p)
			cur.Tag = r.String()
			if err := r.Done(); err != nil {
				return out, c.fail(err)
			}
			out = append(out, cur)
			cur = Result{}
		case wire.Ready:
			if err := c.ready(typ, p); err != nil {
				return out, c.fail(err)
			}
			return out, failed
		default:
			return out, c.fail(fmt.Errorf("sphinx: unexpected message %q", typ))
		}
	}
}

func (c *Conn) fail(err error) error {
	c.broken = err
	c.c.Close()
	return err
}

// Ping checks that the server answers.
func (c *Conn) Ping() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.broken != nil {
		return c.broken
	}
	if _, err := c.c.Write(c.w.Start(wire.Ping).Finish()); err != nil {
		return c.fail(err)
	}
	typ, _, err := c.read()
	if err == nil && typ != wire.Pong {
		err = fmt.Errorf("sphinx: expected Pong, got %q", typ)
	}
	if err != nil {
		return c.fail(err)
	}
	return nil
}

// TxState is 'I' outside a transaction, 'T' inside one and 'E' in a failed
// one, as of the last Query.
func (c *Conn) TxState() byte {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.state
}

// Close says goodbye and closes the connection. The server rolls back an open
// transaction.
func (c *Conn) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.broken != nil {
		return nil
	}
	c.c.Write(c.w.Start(wire.Bye).Finish())
	c.broken = net.ErrClosed
	return c.c.Close()
}
