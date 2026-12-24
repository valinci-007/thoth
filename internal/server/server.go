package server

import (
	"bufio"
	"crypto/subtle"
	"errors"
	"io"
	"log/slog"
	"net"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"thoth/internal/access"
	"thoth/internal/errs"
	"thoth/internal/exec"
	"thoth/internal/wire"
)

// Version is what Welcome reports.
const Version = "Thoth 1.0"

// Server accepts Sphinx connections and runs their queries on the engine,
// one goroutine per connection.
type Server struct {
	e   *Engine
	log *slog.Logger
	ln  net.Listener

	mu      sync.Mutex
	conns   map[*conn]bool
	closing bool
	wg      sync.WaitGroup
	open    atomic.Int64
}

type conn struct {
	srv  *Server
	nc   net.Conn
	r    *bufio.Reader
	w    *bufio.Writer
	b    wire.Builder
	sess *Session

	mu   sync.Mutex
	busy bool // running a query, or inside a transaction
}

// Listen opens the listener on the configured address.
func Listen(e *Engine, log *slog.Logger) (*Server, error) {
	ln, err := net.Listen("tcp", net.JoinHostPort(e.cfg.ListenAddress, strconv.Itoa(e.cfg.Port)))
	if err != nil {
		return nil, err
	}
	return &Server{e: e, log: log, ln: ln, conns: map[*conn]bool{}}, nil
}

// Addr is the address actually bound (useful with port 0).
func (s *Server) Addr() string { return s.ln.Addr().String() }

// Serve accepts connections until Shutdown.
func (s *Server) Serve() error {
	for {
		nc, err := s.ln.Accept()
		if err != nil {
			if errors.Is(err, net.ErrClosed) {
				return nil
			}
			s.log.Error("accept failed", "err", err)
			time.Sleep(50 * time.Millisecond) // e.g. out of file descriptors
			continue
		}
		c := &conn{srv: s, nc: nc, r: bufio.NewReaderSize(nc, 32<<10), w: bufio.NewWriterSize(nc, 32<<10)}
		s.mu.Lock()
		if s.closing {
			s.mu.Unlock()
			nc.Close()
			continue
		}
		s.conns[c] = true
		s.wg.Add(1)
		s.mu.Unlock()
		go c.run()
	}
}

// Shutdown stops accepting, closes idle sessions at once, gives the others up
// to wait to finish and then cuts them off; their transactions roll back.
func (s *Server) Shutdown(wait time.Duration) {
	s.mu.Lock()
	s.closing = true
	s.mu.Unlock()
	s.ln.Close()
	deadline := time.Now().Add(wait)
	for {
		force := !time.Now().Before(deadline)
		s.mu.Lock()
		n := len(s.conns)
		for c := range s.conns {
			c.mu.Lock()
			if !c.busy || force {
				c.nc.Close()
				if force && c.sess != nil {
					s.e.Cancel(c.sess)
				}
			}
			c.mu.Unlock()
		}
		s.mu.Unlock()
		if n == 0 || force {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	s.wg.Wait()
}

func (s *Server) isClosing() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.closing
}

func (c *conn) setBusy(b bool) {
	c.mu.Lock()
	c.busy = b
	c.mu.Unlock()
}

func (c *conn) run() {
	s := c.srv
	defer s.wg.Done()
	defer func() {
		if r := recover(); r != nil {
			s.log.Error("session crashed", "panic", r, "stack", stack())
			c.sendError(errs.New(errs.Internal, "internal error; see the server log"))
			c.w.Flush()
		}
		if c.sess != nil {
			s.e.EndSession(c.sess)
			s.open.Add(-1)
			s.log.Debug("session closed", "session", c.sess.ID)
		}
		c.nc.Close()
		s.mu.Lock()
		delete(s.conns, c)
		s.mu.Unlock()
	}()
	if !c.login() {
		return
	}
	var buf []byte
	for {
		c.setBusy(c.sess.InTxn())
		if s.isClosing() && !c.sess.InTxn() {
			return
		}
		typ, p, err := wire.ReadFrame(c.r, buf, wire.MaxFrame)
		if err != nil {
			if errors.Is(err, wire.ErrTooLarge) {
				c.reject(err)
			}
			return
		}
		buf = p
		switch typ {
		case wire.Query:
			text, err := wire.ParseQuery(p)
			if err != nil {
				c.reject(err)
				return
			}
			c.setBusy(true)
			if err := s.e.ExecuteTo(c.sess, text, &wireSink{c: c}); err != nil {
				var ne net.Error
				if errors.As(err, &ne) {
					return // the client is gone
				}
				if errs.CodeOf(err) == errs.Internal {
					s.log.Error("query failed", "session", c.sess.ID, "err", err)
				}
				if c.sendError(err) != nil {
					return
				}
			}
			if c.sendReady() != nil {
				return
			}
			if len(buf) > 1<<20 {
				buf = nil // do not keep a huge query's memory
			}
		case wire.Ping:
			c.w.Write(c.b.Start(wire.Pong).Finish())
			if c.w.Flush() != nil {
				return
			}
		case wire.Bye:
			return
		default:
			c.reject(wire.ErrMalformed)
			return
		}
	}
}

// reject reports a protocol violation; the connection closes after it.
func (c *conn) reject(err error) {
	c.farewell(errs.New(errs.ProtocolViolation, "%v", err))
}

// farewell sends a last error and lets the client read it: closing with
// unread input would reset the connection and could destroy the message.
func (c *conn) farewell(err error) {
	c.sendError(err)
	c.w.Flush()
	if t, ok := c.nc.(*net.TCPConn); ok {
		t.CloseWrite()
	}
	c.nc.SetReadDeadline(time.Now().Add(time.Second))
	io.CopyN(io.Discard, c.r, 2*wire.MaxFrame)
}

func (c *conn) login() bool {
	s := c.srv
	c.nc.SetReadDeadline(time.Now().Add(30 * time.Second))
	typ, p, err := wire.ReadFrame(c.r, nil, wire.MaxHello)
	if err != nil {
		if errors.Is(err, wire.ErrTooLarge) {
			c.reject(err)
		}
		return false
	}
	if typ != wire.Hello {
		c.reject(errs.New(errs.ProtocolViolation, "expected Hello"))
		return false
	}
	h, err := wire.ParseHello(p)
	if err != nil {
		c.reject(err)
		return false
	}
	if h.Version != wire.Version {
		c.farewell(errs.New(errs.ProtocolViolation, "protocol version %d is not supported, this server speaks %d", h.Version, wire.Version))
		return false
	}
	userOK := subtle.ConstantTimeCompare([]byte(h.User), []byte(s.e.cfg.User))
	passOK := subtle.ConstantTimeCompare([]byte(h.Password), []byte(s.e.cfg.Password))
	if userOK&passOK != 1 {
		s.log.Warn("login failed", "remote", c.nc.RemoteAddr().String())
		c.farewell(errs.New(errs.InvalidPassword, "wrong user or password"))
		return false
	}
	if s.open.Add(1) > int64(s.e.cfg.MaxConnections) {
		s.open.Add(-1)
		c.farewell(errs.New(errs.TooManyConnections, "too many connections (max_connections = %d)", s.e.cfg.MaxConnections))
		return false
	}
	c.nc.SetReadDeadline(time.Time{})
	sess := s.e.NewSession()
	sess.Remote = c.nc.RemoteAddr().String()
	c.mu.Lock()
	c.sess = sess
	c.mu.Unlock()
	s.log.Debug("session opened", "session", sess.ID, "remote", sess.Remote)
	c.w.Write(c.b.Start(wire.Welcome).String(Version).Uint64(sess.ID).Finish())
	return c.sendReady() == nil
}

func (c *conn) sendError(err error) error {
	_, werr := c.w.Write(wire.BuildError(&c.b, errs.CodeOf(err), errs.MessageOf(err)))
	return werr
}

func (c *conn) sendReady() error {
	c.w.Write(c.b.Start(wire.Ready).Byte(c.sess.State()).Finish())
	return c.w.Flush()
}

// wireSink streams results to the client.
type wireSink struct{ c *conn }

func (k *wireSink) Columns(s exec.Schema) error {
	b := k.c.b.Start(wire.RowDesc).Uint16(uint16(len(s)))
	for _, c := range s {
		b.String(c.Name).Byte(byte(c.Type))
	}
	_, err := k.c.w.Write(b.Finish())
	return err
}

func (k *wireSink) Row(row []access.Value) error {
	b := k.c.b.Start(wire.Row)
	for i := range row {
		if row[i].Null {
			b.Byte(1)
		} else {
			b.Byte(0).String(row[i].Text())
		}
	}
	_, err := k.c.w.Write(b.Finish())
	return err
}

func (k *wireSink) Complete(tag string) error {
	_, err := k.c.w.Write(k.c.b.Start(wire.Complete).String(tag).Finish())
	return err
}
