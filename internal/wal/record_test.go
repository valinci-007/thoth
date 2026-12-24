package wal

import (
	"bytes"
	"reflect"
	"testing"

	"thoth/internal/storage"
)

func sampleRecords() []Record {
	img := bytes.Repeat([]byte{7}, storage.PageSize)
	pid := storage.PageID{File: 3, Page: 9}
	return []Record{
		{Type: Begin, Txid: 5},
		{Type: Commit, Txid: 5},
		{Type: Abort, Txid: 6},
		{Type: PageInit, Txid: 5, Page: pid, PageType: storage.PageTypeHeap},
		{Type: HeapInsert, Txid: 5, Page: pid, Slot: 4, Data: []byte("tuple")},
		{Type: HeapSetXmax, Txid: 5, Page: pid, Slot: 4, Xmax: 99},
		{Type: HeapCompact, Page: pid, Data: img},
		{Type: BTreeInsert, Page: pid, Slot: 1, Data: []byte("key"), More: true},
		{Type: BTreeDelete, Page: pid, Slot: 1},
		{Type: FullPageImage, Page: pid, Data: img, More: true},
		{Type: FileCreate, Txid: 5, Page: storage.PageID{File: 12}},
		{Type: FileDrop, Txid: 5, Page: storage.PageID{File: 12}},
		{Type: CheckpointRec, RedoLSN: 77, NextTxid: 100, Active: []uint64{5, 8}},
	}
}

func TestRecordRoundTrip(t *testing.T) {
	for _, r := range sampleRecords() {
		r.LSN = 1234
		b := r.AppendTo(nil)
		if len(b) != r.EncodedLen() {
			t.Fatalf("%s: encoded %d bytes, EncodedLen says %d", r.Type, len(b), r.EncodedLen())
		}
		got, err := Decode(b, 1234)
		if err != nil {
			t.Fatalf("%s: %v", r.Type, err)
		}
		if !reflect.DeepEqual(got, r) {
			t.Fatalf("%s: got %+v want %+v", r.Type, got, r)
		}
		if _, err := Decode(b, 1235); err == nil {
			t.Fatalf("%s: accepted at the wrong LSN", r.Type)
		}
		for _, i := range []int{0, 5, 9, 20, 24, len(b) - 1} {
			c := append([]byte(nil), b...)
			c[i] ^= 0x10
			if _, err := Decode(c, 1234); err == nil {
				t.Fatalf("%s: flipped byte %d accepted", r.Type, i)
			}
		}
		if _, err := Decode(b[:len(b)-1], 1234); err == nil {
			t.Fatalf("%s: truncated record accepted", r.Type)
		}
	}
}

func FuzzDecodeRecord(f *testing.F) {
	for _, r := range sampleRecords() {
		r.LSN = 1
		f.Add(r.AppendTo(nil))
	}
	f.Fuzz(func(t *testing.T, b []byte) {
		if r, err := Decode(b, 1); err == nil {
			if got := r.AppendTo(nil); !bytes.Equal(got, b) && len(got) == len(b) {
				t.Fatalf("re-encode differs")
			}
		}
	})
}
