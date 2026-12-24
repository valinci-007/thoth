package server

import (
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"log/slog"

	"thoth/client"
	"thoth/internal/wire"
)

func startServer(t testing.TB, tune func(*Engine)) *Server {
	t.Helper()
	e := newTestEngine(t)
	e.cfg.Port = 0
	if tune != nil {
		tune(e)
	}
	s, err := Listen(e, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	go s.Serve()
	t.Cleanup(func() { s.Shutdown(0) })
	return s
}

func dial(t testing.TB, s *Server) *client.Conn {
	t.Helper()
	c, err := client.Dial(s.Addr(), "thoth", "thoth")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	return c
}

func codeOf(err error) string {
	if e, ok := err.(*client.Error); ok {
		return e.Code
	}
	return fmt.Sprint(err)
}

func TestClientRoundTrip(t *testing.T) {
	s := startServer(t, nil)
	c := dial(t, s)
	rs, err := c.Query("CREATE TABLE t (a INT, b VARCHAR(10)); INSERT INTO t VALUES (1, 'x'), (2, NULL); SELECT * FROM t")
	if err != nil {
		t.Fatal(err)
	}
	if len(rs) != 3 || rs[1].Tag != "INSERT 2" || rs[2].Tag != "SELECT 2" || rs[2].Columns[1] != (client.Column{Name: "b", Type: client.TypeVarchar}) {
		t.Fatalf("results %+v", rs)
	}
	if r := rs[2].Rows; r[0][1].Text != "x" || !r[1][1].Null {
		t.Fatalf("rows %v", r)
	}
	// An error returns the results before it and skips the rest.
	rs, err = c.Query("SELECT 1; SELECT * FROM nope; SELECT 2")
	if len(rs) != 1 || codeOf(err) != "42P01" {
		t.Fatalf("%d results, err %v", len(rs), err)
	}
	if err := c.Ping(); err != nil {
		t.Fatal(err)
	}
	if _, err = c.Query("SELEC"); codeOf(err) != "42601" {
		t.Fatalf("err = %v", err)
	}
	if rs, err := c.Query(""); err != nil || len(rs) != 0 {
		t.Fatalf("empty query: %v %v", rs, err)
	}
	if c.TxState() != 'I' {
		t.Fatalf("state %q", c.TxState())
	}
}

func TestLoginChecks(t *testing.T) {
	s := startServer(t, func(e *Engine) { e.cfg.MaxConnections = 2 })
	if _, err := client.Dial(s.Addr(), "thoth", "wrong"); codeOf(err) != "28P01" {
		t.Fatalf("err = %v", err)
	}
	a := dial(t, s)
	dial(t, s)
	if _, err := client.Dial(s.Addr(), "thoth", "thoth"); codeOf(err) != "53300" {
		t.Fatalf("err = %v", err)
	}
	a.Close()
	for i := 0; ; i++ { // the slot frees once the server notices
		if c, err := client.Dial(s.Addr(), "thoth", "thoth"); err == nil {
			c.Close()
			break
		} else if i > 100 {
			t.Fatal(err)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestProtocolViolations(t *testing.T) {
	s := startServer(t, nil)
	var w wire.Builder
	hello := append([]byte(nil), w.Start(wire.Hello).Uint16(1).String("thoth").String("thoth").Finish()...)
	tooBig := binary.BigEndian.AppendUint32([]byte{wire.Query}, wire.MaxFrame+1)
	for name, c := range map[string]struct {
		login bool
		send  []byte
	}{
		"query before hello": {false, append([]byte(nil), w.Start(wire.Query).String("SELECT 1").Finish()...)},
		"wrong version":      {false, append([]byte(nil), w.Start(wire.Hello).Uint16(9).Finish()...)},
		"short hello":        {false, append([]byte(nil), w.Start(wire.Hello).Uint16(1).Finish()...)},
		"unknown type":       {true, append([]byte(nil), w.Start('?').Finish()...)},
		"too big":            {true, tooBig},
		"bad string":         {true, append([]byte(nil), w.Start(wire.Query).Uint16(1).Finish()...)},
	} {
		nc, err := net.Dial("tcp", s.Addr())
		if err != nil {
			t.Fatal(err)
		}
		nc.SetDeadline(time.Now().Add(5 * time.Second))
		if c.login {
			nc.Write(hello)
			for _, want := range []byte{wire.Welcome, wire.Ready} {
				if typ, _, err := wire.ReadFrame(nc, nil, wire.MaxFrame); err != nil || typ != want {
					t.Fatalf("%s: login got %q %v", name, typ, err)
				}
			}
		}
		nc.Write(c.send)
		typ, p, err := wire.ReadFrame(nc, nil, wire.MaxFrame)
		if err != nil || typ != wire.Error {
			t.Fatalf("%s: got %q %v", name, typ, err)
		}
		if code, _, _ := wire.ParseError(p); code != "08P01" {
			t.Fatalf("%s: code %s", name, code)
		}
		if _, _, err := wire.ReadFrame(nc, nil, wire.MaxFrame); err != io.EOF {
			t.Fatalf("%s: connection stayed open: %v", name, err)
		}
		nc.Close()
	}
}

func TestLargeResultAndManyClients(t *testing.T) {
	s := startServer(t, nil)
	c := dial(t, s)
	if _, err := c.Query("CREATE TABLE t (a INT, b VARCHAR(100))"); err != nil {
		t.Fatal(err)
	}
	var b strings.Builder
	b.WriteString("INSERT INTO t VALUES ")
	for i := 0; i < 20000; i++ {
		if i > 0 {
			b.WriteByte(',')
		}
		fmt.Fprintf(&b, "(%d, '%s')", i, strings.Repeat("y", 60))
	}
	if _, err := c.Query(b.String()); err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			c, err := client.Dial(s.Addr(), "thoth", "thoth")
			if err != nil {
				t.Error(err)
				return
			}
			defer c.Close()
			rs, err := c.Query("SELECT * FROM t")
			if err != nil || len(rs[0].Rows) != 20000 {
				t.Errorf("err %v", err)
			}
		}()
	}
	wg.Wait()
}

// Random bytes after login must never take the server down.
func FuzzServerInput(f *testing.F) {
	s := startServer(f, nil)
	var w wire.Builder
	hello := append([]byte(nil), w.Start(wire.Hello).Uint16(1).String("thoth").String("thoth").Finish()...)
	f.Add(append([]byte(nil), w.Start(wire.Query).String("SELECT 1").Finish()...))
	f.Add([]byte("P\x00\x00\x00\x00X\x00\x00\x00\x00"))
	f.Fuzz(func(t *testing.T, b []byte) {
		nc, err := net.Dial("tcp", s.Addr())
		if err != nil {
			t.Fatal(err)
		}
		nc.SetDeadline(time.Now().Add(5 * time.Second))
		nc.Write(append(hello, b...))
		nc.(*net.TCPConn).CloseWrite()
		if _, err := io.Copy(io.Discard, nc); err != nil && strings.Contains(err.Error(), "timeout") {
			t.Fatal("server hangs")
		}
		nc.Close()
	})
}
