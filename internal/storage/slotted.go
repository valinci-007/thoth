package storage

import (
	"encoding/binary"
	"fmt"
)

// Slotted page operations, shared by heap pages (slot numbers are stable) and
// B+tree pages (slots are kept in key order). A slot is offset (2 bytes) +
// length (2 bytes); length 0 marks a free slot. The slot array grows up from
// the header, data grows down from the page end.

// SlotSize is the size of one slot array entry.
const SlotSize = 4

// FlagFreeSlots is set on heap pages that have at least one free slot below
// the slot count, so inserts know whether searching for one is worthwhile.
const FlagFreeSlots = 0x01

// MaxTupleSize is the largest item that fits on an otherwise empty page.
const MaxTupleSize = PageSize - HeaderSize - SlotSize

func slotPos(i int) int { return HeaderSize + i*SlotSize }

// Slot returns the offset and length stored in slot i.
func Slot(b []byte, i int) (off, length int) {
	p := slotPos(i)
	return int(binary.BigEndian.Uint16(b[p:])), int(binary.BigEndian.Uint16(b[p+2:]))
}

func setSlot(b []byte, i, off, length int) {
	p := slotPos(i)
	binary.BigEndian.PutUint16(b[p:], uint16(off))
	binary.BigEndian.PutUint16(b[p+2:], uint16(length))
}

// Item returns the bytes in slot i, or nil if the slot is free or out of
// range. The slice aliases the page.
func Item(b []byte, i int) []byte {
	if i < 0 || i >= int(SlotCount(b)) {
		return nil
	}
	off, n := Slot(b, i)
	if n == 0 {
		return nil
	}
	return b[off : off+n : off+n]
}

// ContiguousFree is the gap between the slot array and the data.
func ContiguousFree(b []byte) int { return FreeEndInt(b) - int(FreeStart(b)) }

// TotalFree is the free space after a compaction.
func TotalFree(b []byte) int {
	used := 0
	for i, n := 0, int(SlotCount(b)); i < n; i++ {
		_, l := Slot(b, i)
		used += l
	}
	return PageSize - int(FreeStart(b)) - used
}

// Compact moves all items to the page end, removing the holes between them.
// Slot numbers do not change.
func Compact(b []byte) {
	var old [PageSize]byte
	copy(old[:], b)
	end := PageSize
	for i, n := 0, int(SlotCount(b)); i < n; i++ {
		off, l := Slot(old[:], i)
		if l == 0 {
			continue
		}
		end -= l
		copy(b[end:], old[off:off+l])
		setSlot(b, i, end, l)
	}
	SetFreeEndInt(b, end)
}

func place(b []byte, item []byte) int {
	end := FreeEndInt(b) - len(item)
	copy(b[end:], item)
	SetFreeEndInt(b, end)
	return end
}

// FreeSlot returns a slot an insert may use: a free one if the page has any,
// else the slot count (append).
func FreeSlot(b []byte) int {
	n := int(SlotCount(b))
	if Flags(b)&FlagFreeSlots != 0 {
		for i := 0; i < n; i++ {
			if _, l := Slot(b, i); l == 0 {
				return i
			}
		}
	}
	return n
}

// PutItem stores item in the given slot, which must be free or the slot count
// (append). It compacts the page when the space is there but fragmented.
func PutItem(b []byte, slot int, item []byte) error {
	n := int(SlotCount(b))
	if slot > n || len(item) == 0 {
		return fmt.Errorf("storage: put into slot %d of %d (len %d)", slot, n, len(item))
	}
	need := len(item)
	if slot == n {
		need += SlotSize
	} else if _, l := Slot(b, slot); l != 0 {
		return fmt.Errorf("storage: slot %d is in use", slot)
	}
	if ContiguousFree(b) < need {
		if TotalFree(b) < need {
			return fmt.Errorf("storage: page full (need %d, have %d)", need, TotalFree(b))
		}
		Compact(b)
	}
	if slot == n {
		SetSlotCount(b, uint16(n+1))
		SetFreeStart(b, uint16(slotPos(n+1)))
	}
	setSlot(b, slot, place(b, item), len(item))
	return nil
}

// FreeItem marks a slot free. The bytes are reclaimed by Compact.
func FreeItem(b []byte, slot int) {
	if slot < int(SlotCount(b)) {
		setSlot(b, slot, 0, 0)
		SetFlags(b, Flags(b)|FlagFreeSlots)
	}
}

// InsertItemAt inserts item at position pos, shifting later slots up. Used by
// B+tree pages, where slot order is key order.
func InsertItemAt(b []byte, pos int, item []byte) error {
	n := int(SlotCount(b))
	if pos < 0 || pos > n || len(item) == 0 {
		return fmt.Errorf("storage: insert at position %d of %d (len %d)", pos, n, len(item))
	}
	need := len(item) + SlotSize
	if ContiguousFree(b) < need {
		if TotalFree(b) < need {
			return fmt.Errorf("storage: page full (need %d, have %d)", need, TotalFree(b))
		}
		Compact(b)
	}
	copy(b[slotPos(pos+1):slotPos(n+1)], b[slotPos(pos):slotPos(n)])
	SetSlotCount(b, uint16(n+1))
	SetFreeStart(b, uint16(slotPos(n+1)))
	setSlot(b, pos, place(b, item), len(item))
	return nil
}

// DeleteItemAt removes position pos, shifting later slots down.
func DeleteItemAt(b []byte, pos int) error {
	n := int(SlotCount(b))
	if pos < 0 || pos >= n {
		return fmt.Errorf("storage: delete position %d of %d", pos, n)
	}
	copy(b[slotPos(pos):slotPos(n-1)], b[slotPos(pos+1):slotPos(n)])
	SetSlotCount(b, uint16(n-1))
	SetFreeStart(b, uint16(slotPos(n-1)))
	return nil
}

// Tuple header layout: xmin (8), xmax (8), infomask (2), then the null bitmap
// and the column values. The header lives here because WAL redo needs it.
const (
	TupleXminOff     = 0
	TupleXmaxOff     = 8
	TupleInfomaskOff = 16
	TupleHeaderSize  = 18
)

// Infomask hint bits. They only cache transaction status and are never
// logged; losing them is harmless.
const (
	HintXminCommitted = 0x1
	HintXminAborted   = 0x2
	HintXmaxCommitted = 0x4
	HintXmaxAborted   = 0x8
)

// TupleXmin returns the inserting transaction id.
func TupleXmin(t []byte) uint64 { return binary.BigEndian.Uint64(t[TupleXminOff:]) }

// TupleXmax returns the deleting transaction id, 0 if live.
func TupleXmax(t []byte) uint64 { return binary.BigEndian.Uint64(t[TupleXmaxOff:]) }

// TupleInfomask returns the hint bits.
func TupleInfomask(t []byte) uint16 { return binary.BigEndian.Uint16(t[TupleInfomaskOff:]) }

// SetTupleXmin stores the inserting transaction id.
func SetTupleXmin(t []byte, x uint64) { binary.BigEndian.PutUint64(t[TupleXminOff:], x) }

// SetTupleXmax stores the deleting transaction id and clears its hint bits.
func SetTupleXmax(t []byte, x uint64) {
	binary.BigEndian.PutUint64(t[TupleXmaxOff:], x)
	SetTupleInfomask(t, TupleInfomask(t)&^(HintXmaxCommitted|HintXmaxAborted))
}

// SetTupleInfomask stores the hint bits.
func SetTupleInfomask(t []byte, m uint16) { binary.BigEndian.PutUint16(t[TupleInfomaskOff:], m) }
