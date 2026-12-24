package storage

import (
	"bytes"
	"errors"
	"math/rand"
	"os"
	"path/filepath"
	"testing"
)

func TestPageRoundTripAfterReopen(t *testing.T) {
	dir := t.TempDir()
	d, err := OpenDiskManager(dir)
	if err != nil {
		t.Fatal(err)
	}
	if err := d.CreateFile(7); err != nil {
		t.Fatal(err)
	}
	rng := rand.New(rand.NewSource(1))
	want := make([][]byte, 5)
	for i := range want {
		n, err := d.Allocate(7)
		if err != nil {
			t.Fatal(err)
		}
		b := make([]byte, PageSize)
		InitPage(b, PageTypeHeap)
		rng.Read(b[HeaderSize:])
		SetPageLSN(b, uint64(100+i))
		if err := d.WritePage(PageID{7, n}, b); err != nil {
			t.Fatal(err)
		}
		want[i] = append([]byte(nil), b...)
	}
	if err := d.SyncAll(); err != nil {
		t.Fatal(err)
	}
	d.Close()

	d2, err := OpenDiskManager(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer d2.Close()
	if n, _ := d2.NumPages(7); n != 5 {
		t.Fatalf("pages = %d, want 5", n)
	}
	for i := range want {
		got := make([]byte, PageSize)
		if err := d2.ReadPage(PageID{7, uint32(i)}, got); err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(got, want[i]) {
			t.Fatalf("page %d differs after reopen", i)
		}
	}
}

func TestFlippedByteDetected(t *testing.T) {
	dir := t.TempDir()
	d, _ := OpenDiskManager(dir)
	d.CreateFile(3)
	n, _ := d.Allocate(3)
	b := make([]byte, PageSize)
	InitPage(b, PageTypeHeap)
	copy(b[100:], "hello thoth")
	if err := d.WritePage(PageID{3, n}, b); err != nil {
		t.Fatal(err)
	}
	d.Close()

	path := filepath.Join(dir, "base", "3.dat")
	raw, _ := os.ReadFile(path)
	raw[105] ^= 0x01
	os.WriteFile(path, raw, 0o644)

	d2, _ := OpenDiskManager(dir)
	defer d2.Close()
	err := d2.ReadPage(PageID{3, 0}, make([]byte, PageSize))
	if !errors.Is(err, ErrCorrupt) {
		t.Fatalf("err = %v, want ErrCorrupt", err)
	}
}

func TestUnwrittenPageReadsZero(t *testing.T) {
	d, _ := OpenDiskManager(t.TempDir())
	defer d.Close()
	d.CreateFile(1)
	buf := bytes.Repeat([]byte{0xAA}, PageSize)
	if err := d.ReadPage(PageID{1, 9}, buf); err != nil {
		t.Fatal(err)
	}
	if !isZero(buf) {
		t.Fatal("unwritten page should read as zeros")
	}
}

func TestControlFile(t *testing.T) {
	dir := t.TempDir()
	c := &Control{Version: FormatVersion, CheckpointLSN: 12345, NextTxid: 99, CleanShutdown: true}
	if err := WriteControl(dir, c); err != nil {
		t.Fatal(err)
	}
	got, err := ReadControl(dir)
	if err != nil {
		t.Fatal(err)
	}
	if *got != *c {
		t.Fatalf("got %+v want %+v", got, c)
	}
	raw, _ := os.ReadFile(ControlPath(dir))
	raw[10] ^= 0xFF
	if _, err := DecodeControl(raw); err == nil {
		t.Fatal("corrupted control file accepted")
	}
}

func TestMetaPage(t *testing.T) {
	b := make([]byte, PageSize)
	InitMeta(b, FileTypeIndex, 42)
	SetMetaRoot(b, 7)
	if !IsMeta(b) || MetaOwner(b) != 42 || MetaRoot(b) != 7 || MetaFileType(b) != FileTypeIndex {
		t.Fatal("meta page fields wrong")
	}
}
