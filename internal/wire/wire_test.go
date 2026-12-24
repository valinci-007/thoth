package wire

import (
	"bytes"
	"errors"
	"io"
	"strings"
	"testing"
)

func TestFrameRoundTrip(t *testing.T) {
	var w Builder
	big := strings.Repeat("q", 3<<20)
	var stream bytes.Buffer
	stream.Write(w.Start(Hello).Uint16(Version).String("u").String("p").Finish())
	stream.Write(w.Start(Query).String(big).Finish())
	stream.Write(w.Start(RowDesc).Uint16(2).String("a").Byte(1).String("b").Byte(4).Finish())
	stream.Write(w.Start(Row).Byte(1).Byte(0).String("x").Finish())
	stream.Write(BuildError(&w, "42601", "bad"))
	stream.Write(w.Start(Bye).Finish())

	var buf []byte
	read := func(want byte) []byte {
		t.Helper()
		typ, p, err := ReadFrame(&stream, buf, MaxFrame)
		if err != nil || typ != want {
			t.Fatalf("got %q, %v; want %q", typ, err, want)
		}
		buf = p
		return p
	}
	if h, err := ParseHello(read(Hello)); err != nil || h != (HelloMsg{Version, "u", "p"}) {
		t.Fatalf("hello %+v %v", h, err)
	}
	if q, err := ParseQuery(read(Query)); err != nil || q != big {
		t.Fatalf("query of %d bytes, %v", len(q), err)
	}
	if c, err := ParseRowDesc(read(RowDesc)); err != nil || len(c) != 2 || c[1] != (Column{"b", 4}) {
		t.Fatalf("rowdesc %v %v", c, err)
	}
	var got []string
	if err := ParseRow(read(Row), 2, func(_ int, null bool, s string) {
		if null {
			s = "<null>"
		}
		got = append(got, s)
	}); err != nil || strings.Join(got, ",") != "<null>,x" {
		t.Fatalf("row %v %v", got, err)
	}
	if c, m, err := ParseError(read(Error)); err != nil || c != "42601" || m != "bad" {
		t.Fatalf("error %q %q %v", c, m, err)
	}
	read(Bye)
	if _, _, err := ReadFrame(&stream, nil, MaxFrame); err != io.EOF {
		t.Fatalf("err = %v, want EOF", err)
	}
}

func TestBadFrames(t *testing.T) {
	if _, _, err := ReadFrame(strings.NewReader("Q\xff\xff\xff\xff"), nil, MaxFrame); !errors.Is(err, ErrTooLarge) {
		t.Fatalf("err = %v", err)
	}
	if _, _, err := ReadFrame(strings.NewReader("Q\x00\x00\x00\x05ab"), nil, MaxFrame); err != io.ErrUnexpectedEOF {
		t.Fatalf("err = %v", err)
	}
	for _, p := range []string{"", "\x00", "\x00\x00\x00\x09abc", "\x00\x00\x00\x01ab", "\xff\xff\xff\xff"} {
		if _, err := ParseQuery([]byte(p)); err == nil {
			t.Fatalf("query payload %q accepted", p)
		}
	}
}

// Acceptance check for M5: a fuzz run of the frame decoder finds no crash.
func FuzzFrameDecoder(f *testing.F) {
	var w Builder
	f.Add(append([]byte(nil), w.Start(Hello).Uint16(1).String("u").String("p").Finish()...))
	f.Add(append([]byte(nil), w.Start(Query).String("SELECT 1").Finish()...))
	f.Add(append([]byte(nil), w.Start(RowDesc).Uint16(1).String("a").Byte(1).Finish()...))
	f.Add(append([]byte(nil), w.Start(Row).Byte(0).String("a").Finish()...))
	f.Add(append([]byte(nil), BuildError(&w, "XX000", "m")...))
	f.Fuzz(func(t *testing.T, b []byte) {
		r := bytes.NewReader(b)
		for {
			_, p, err := ReadFrame(r, nil, MaxFrame)
			if err != nil {
				return
			}
			_, _ = ParseHello(p)
			_, _ = ParseQuery(p)
			_, _ = ParseRowDesc(p)
			_ = ParseRow(p, 3, func(int, bool, string) {})
			_, _, _ = ParseError(p)
		}
	})
}
