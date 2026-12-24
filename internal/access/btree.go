package access

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"slices"
	"sort"
	"sync"

	"thoth/internal/buffer"
	"thoth/internal/errs"
	"thoth/internal/storage"
	"thoth/internal/txn"
	"thoth/internal/wal"
)

// BTreeIndex is the index contract.
type BTreeIndex interface {
	Insert(key []byte, rid storage.RecordID) error
	Delete(key []byte, rid storage.RecordID) error
	Range(lo []byte, loInc bool, hi []byte, hiInc bool) EntryIterator
}

// EntryIterator walks index entries in key order. The key is valid until the
// next call.
type EntryIterator interface {
	Next() (key []byte, rid storage.RecordID, ok bool, err error)
}

// BTree is a B+tree of (key, record id) entries, which are unique because of
// the record id.
//
// A leaf holds sorted entries and the page number of its right sibling (0 for
// the last one). An internal page holds its first child in the header and then
// (separator, child) items: the child contains the entries from the separator
// up to the next one. The page flags hold the level, 0 for leaves. Entries
// never move left and pages are never freed, so sibling pointers stay valid.
//
// The root always stays on the same page. When it splits, its content moves to
// two new pages below it.
type BTree struct {
	pool     *buffer.Pool
	FileID   uint32
	heapFile uint32
	root     uint32
	maxEntry int

	// unique serializes "is the key free?" plus insert for equal keys.
	unique [64]sync.Mutex
}

// RootPage is where every index keeps its root.
const RootPage = 1

const childLen = 4

// CreateBTree makes an empty index file.
func CreateBTree(pool *buffer.Pool, t *txn.Txn, fileID, indexID, heapFile uint32, col *Column) (*BTree, error) {
	if err := createFile(pool, t, fileID, storage.FileTypeIndex, indexID, RootPage); err != nil {
		return nil, err
	}
	pg, err := pool.NewPage(fileID)
	if err != nil {
		return nil, err
	}
	defer pool.Unpin(pg, true)
	if pg.ID.Page != RootPage {
		return nil, errs.New(errs.Internal, "new index file %d is not empty", fileID)
	}
	if err := pool.Change(pg, wal.Record{Type: wal.PageInit, Txid: t.ID, PageType: storage.PageTypeLeaf}); err != nil {
		return nil, err
	}
	return OpenBTree(pool, fileID, RootPage, heapFile, col), nil
}

// OpenBTree attaches to an existing index file.
func OpenBTree(pool *buffer.Pool, fileID, root, heapFile uint32, col *Column) *BTree {
	return &BTree{pool: pool, FileID: fileID, heapFile: heapFile, root: root, maxEntry: MaxEntry(col)}
}

func (t *BTree) id(page uint32) storage.PageID { return storage.PageID{File: t.FileID, Page: page} }

func isLeaf(b []byte) bool { return storage.PageType(b) == storage.PageTypeLeaf }
func level(b []byte) uint8 { return storage.Flags(b) }

func checkNode(b []byte) error {
	if t := storage.PageType(b); t != storage.PageTypeLeaf && t != storage.PageTypeInternal {
		return errBadIndex
	}
	return nil
}

func sepOf(item []byte) []byte   { return item[:len(item)-childLen] }
func childOf(item []byte) uint32 { return binary.BigEndian.Uint32(item[len(item)-childLen:]) }

func makeItem(sep []byte, child uint32) []byte {
	return binary.BigEndian.AppendUint32(slices.Clip(sep), child)
}

// childFor returns the child page that covers the entry or bound e.
func childFor(b, e []byte) uint32 {
	n := int(storage.SlotCount(b))
	i := sort.Search(n, func(i int) bool { return bytes.Compare(sepOf(storage.Item(b, i)), e) > 0 })
	if i == 0 {
		return storage.Special(b)
	}
	return childOf(storage.Item(b, i-1))
}

// lowerBound returns the first leaf position whose entry is >= e.
func lowerBound(b, e []byte) int {
	return sort.Search(int(storage.SlotCount(b)), func(i int) bool { return bytes.Compare(storage.Item(b, i), e) >= 0 })
}

// leafFor descends to the leaf that covers e. Shared latches are taken top
// down, each parent released once its child is latched; the leaf is latched in
// the given mode.
func (t *BTree) leafFor(e []byte, mode buffer.Mode) (*buffer.Page, error) {
	pg, err := t.pool.Fetch(t.id(t.root), buffer.ModeRead)
	if err != nil {
		return nil, err
	}
	if isLeaf(pg.Data) && mode == buffer.ModeWrite {
		t.pool.Unpin(pg, false)
		if pg, err = t.pool.Fetch(t.id(t.root), mode); err != nil {
			return nil, err
		}
		if !isLeaf(pg.Data) { // the root split in between
			t.pool.Unpin(pg, false)
			return t.leafFor(e, mode)
		}
	}
	for {
		if err := checkNode(pg.Data); err != nil {
			t.pool.Unpin(pg, false)
			return nil, err
		}
		if isLeaf(pg.Data) {
			return pg, nil
		}
		m := buffer.ModeRead
		if level(pg.Data) == 1 {
			m = mode
		}
		child, err := t.pool.Fetch(t.id(childFor(pg.Data, e)), m)
		t.pool.Unpin(pg, false)
		if err != nil {
			return nil, err
		}
		pg = child
	}
}

// Insert adds an entry. Index changes belong to no transaction: if the
// inserting one aborts, the entry points to an invisible row version.
func (t *BTree) Insert(key []byte, rid storage.RecordID) error {
	e := makeEntry(key, rid)
	if len(e) > t.maxEntry {
		return errs.New(errs.ProgramLimit, "index key is too long: %d bytes", len(key))
	}
	leaf, err := t.leafFor(e, buffer.ModeWrite)
	if err != nil {
		return err
	}
	if storage.TotalFree(leaf.Data) < len(e)+storage.SlotSize {
		t.pool.Unpin(leaf, false)
		return t.insertSplitting(e)
	}
	defer t.pool.Unpin(leaf, false)
	return t.insertAt(leaf, e)
}

func (t *BTree) insertAt(leaf *buffer.Page, e []byte) error {
	pos := lowerBound(leaf.Data, e)
	if bytes.Equal(storage.Item(leaf.Data, pos), e) {
		return nil
	}
	return t.pool.Change(leaf, wal.Record{Type: wal.BTreeInsert, Slot: uint16(pos), Data: e})
}

// insertSplitting is the slow path. It descends with exclusive latches and
// keeps those of the ancestors that a split below could reach.
func (t *BTree) insertSplitting(e []byte) error {
	var path []*buffer.Page // latched, top down; only path[0] may be safe
	var fresh []*buffer.Page
	defer func() {
		for _, p := range append(path, fresh...) {
			t.pool.Unpin(p, false)
		}
	}()
	next := t.root
	for {
		pg, err := t.pool.Fetch(t.id(next), buffer.ModeWrite)
		if err != nil {
			return err
		}
		if err := checkNode(pg.Data); err != nil {
			t.pool.Unpin(pg, false)
			return err
		}
		need := len(e) + storage.SlotSize
		if !isLeaf(pg.Data) {
			need = t.maxEntry + childLen + storage.SlotSize
		}
		if storage.TotalFree(pg.Data) >= need { // it will not split
			for _, p := range path {
				t.pool.Unpin(p, false)
			}
			path = path[:0]
		}
		path = append(path, pg)
		if isLeaf(pg.Data) {
			break
		}
		next = childFor(pg.Data, e)
	}
	leaf := path[len(path)-1]
	if storage.TotalFree(leaf.Data) >= len(e)+storage.SlotSize {
		return t.insertAt(leaf, e) // someone else has split it meanwhile
	}
	if bytes.Equal(storage.Item(leaf.Data, lowerBound(leaf.Data, e)), e) {
		return nil // already there, so nothing to split for
	}

	// Build the new page images first, then log and install them together.
	var pages []*buffer.Page
	var images [][]byte
	set := func(pg *buffer.Page, img []byte) {
		pages, images = append(pages, pg), append(images, img)
	}
	newPage := func() (*buffer.Page, error) {
		pg, err := t.pool.NewPage(t.FileID)
		if err == nil {
			fresh = append(fresh, pg)
		}
		return pg, err
	}
	item := e // what has to go into the page at depth d
	for d := len(path) - 1; ; d-- {
		pg := path[d]
		n := readNode(pg.Data)
		pos := sort.Search(len(n.items), func(i int) bool { return bytes.Compare(n.items[i], item) >= 0 })
		n.items = slices.Insert(n.items, pos, item)
		if n.size() <= storage.PageSize-storage.HeaderSize {
			set(pg, n.image())
			break
		}
		left, right, sep := n.split(pos)
		rp, err := newPage()
		if err != nil {
			return err
		}
		set(rp, right.image())
		if pg.ID.Page != t.root {
			left.link(rp.ID.Page)
			set(pg, left.image())
			item = makeItem(sep, rp.ID.Page)
			continue
		}
		lp, err := newPage()
		if err != nil {
			return err
		}
		left.link(rp.ID.Page)
		set(lp, left.image())
		root := node{level: n.level + 1, special: lp.ID.Page, items: [][]byte{makeItem(sep, rp.ID.Page)}}
		set(pg, root.image())
		break
	}
	return t.pool.ChangeImages(0, pages, images)
}

// node is a page taken apart, for splitting and bulk loading.
type node struct {
	level   uint8
	special uint32 // right sibling of a leaf, first child of an internal page
	items   [][]byte
}

func readNode(b []byte) node {
	n := node{level: level(b), special: storage.Special(b)}
	for i, c := 0, int(storage.SlotCount(b)); i < c; i++ {
		n.items = append(n.items, bytes.Clone(storage.Item(b, i)))
	}
	return n
}

func (n *node) size() int {
	s := 0
	for _, it := range n.items {
		s += len(it) + storage.SlotSize
	}
	return s
}

// link sets a leaf's right sibling.
func (n *node) link(sibling uint32) {
	if n.level == 0 {
		n.special = sibling
	}
}

func (n *node) image() []byte {
	b := make([]byte, storage.PageSize)
	typ := uint8(storage.PageTypeInternal)
	if n.level == 0 {
		typ = storage.PageTypeLeaf
	}
	storage.InitPage(b, typ)
	storage.SetFlags(b, n.level)
	storage.SetSpecial(b, n.special)
	for i, it := range n.items {
		if err := storage.InsertItemAt(b, i, it); err != nil {
			panic("btree: node does not fit its page: " + err.Error())
		}
	}
	return b
}

// split divides an overfull node into two that fit. pos is where the new item
// went: when it is the last one of the rightmost leaf, as with ascending keys,
// the left page stays full instead of half empty.
func (n *node) split(pos int) (left, right node, sep []byte) {
	const room = storage.PageSize - storage.HeaderSize
	total := n.size()
	best, bestCost := -1, 0
	size := 0 // of items[:k]
	for k := 1; k < len(n.items); k++ {
		size += len(n.items[k-1]) + storage.SlotSize
		rest := total - size
		if n.level > 0 { // items[k] moves up
			if k == len(n.items)-1 {
				break
			}
			rest -= len(n.items[k]) + storage.SlotSize
		}
		if size > room || rest > room {
			continue
		}
		cost := max(size, rest) - min(size, rest)
		if n.level == 0 && n.special == 0 && pos == len(n.items)-1 && k == pos {
			cost = -1
		}
		if best < 0 || cost < bestCost {
			best, bestCost = k, cost
		}
	}
	if best < 0 {
		panic(fmt.Sprintf("btree: cannot split %d items of %d bytes", len(n.items), total))
	}
	left = node{level: n.level, special: n.special, items: n.items[:best]}
	if n.level == 0 {
		right = node{special: n.special, items: n.items[best:]}
		return left, right, bytes.Clone(n.items[best])
	}
	up := n.items[best]
	right = node{level: n.level, special: childOf(up), items: n.items[best+1:]}
	return left, right, bytes.Clone(sepOf(up))
}

// Delete removes an entry if it is there. Pages are not merged.
func (t *BTree) Delete(key []byte, rid storage.RecordID) error {
	e := makeEntry(key, rid)
	leaf, err := t.leafFor(e, buffer.ModeWrite)
	if err != nil {
		return err
	}
	defer t.pool.Unpin(leaf, false)
	pos := lowerBound(leaf.Data, e)
	if !bytes.Equal(storage.Item(leaf.Data, pos), e) {
		return nil
	}
	return t.pool.Change(leaf, wal.Record{Type: wal.BTreeDelete, Slot: uint16(pos)})
}

// Range iterates over the entries between two keys; a nil bound is open. An
// entry that is inserted while the iteration runs may or may not appear.
func (t *BTree) Range(lo []byte, loInc bool, hi []byte, hiInc bool) EntryIterator {
	it := &rangeIter{t: t, start: lo, end: hi}
	if lo != nil && !loInc {
		it.start = afterKey(lo)
	}
	if hi != nil && hiInc {
		it.end = afterKey(hi)
	}
	return it
}

// rangeIter copies the matching entries of one leaf at a time, so no latch is
// held between calls.
type rangeIter struct {
	t          *BTree
	start, end []byte
	started    bool
	done       bool
	next       uint32 // sibling to read
	buf        []byte
	ends       []int
	pos        int
}

func (it *rangeIter) Next() ([]byte, storage.RecordID, bool, error) {
	for it.pos >= len(it.ends) {
		if it.done {
			return nil, storage.RecordID{}, false, nil
		}
		if err := it.fill(); err != nil {
			return nil, storage.RecordID{}, false, err
		}
	}
	from := 0
	if it.pos > 0 {
		from = it.ends[it.pos-1]
	}
	k, rid := splitEntry(it.buf[from:it.ends[it.pos]], it.t.heapFile)
	it.pos++
	return k, rid, true, nil
}

func (it *rangeIter) fill() error {
	var pg *buffer.Page
	var err error
	i := 0
	if !it.started {
		it.started = true
		if pg, err = it.t.leafFor(it.start, buffer.ModeRead); err != nil {
			return err
		}
		i = lowerBound(pg.Data, it.start)
	} else {
		if pg, err = it.t.pool.Fetch(it.t.id(it.next), buffer.ModeRead); err != nil {
			return err
		}
		if !isLeaf(pg.Data) {
			it.t.pool.Unpin(pg, false)
			return errBadIndex
		}
	}
	defer it.t.pool.Unpin(pg, false)
	it.buf, it.ends, it.pos = it.buf[:0], it.ends[:0], 0
	for n := int(storage.SlotCount(pg.Data)); i < n; i++ {
		e := storage.Item(pg.Data, i)
		if it.end != nil && bytes.Compare(e, it.end) >= 0 {
			it.done = true
			return nil
		}
		it.buf = append(it.buf, e...)
		it.ends = append(it.ends, len(it.buf))
	}
	it.next = storage.Special(pg.Data)
	it.done = it.next == 0
	return nil
}

// Load fills an empty index from sorted entries, bottom up.
func (t *BTree) Load(entries [][]byte) error {
	const fill = (storage.PageSize - storage.HeaderSize) * 9 / 10
	// pack groups items into nodes of one level.
	pack := func(lvl uint8, items [][]byte) []node {
		var out []node
		cur := node{level: lvl}
		size := 0
		for _, it := range items {
			if size > 0 && size+len(it)+storage.SlotSize > fill {
				out = append(out, cur)
				cur, size = node{level: lvl}, 0
			}
			if lvl > 0 && cur.special == 0 { // the first child has no separator
				cur.special = childOf(it)
				cur.items = [][]byte{} // its separator is remembered in first
				size += 1
				continue
			}
			cur.items = append(cur.items, it)
			size += len(it) + storage.SlotSize
		}
		return append(out, cur)
	}
	items := entries
	for lvl := uint8(0); ; lvl++ {
		nodes := pack(lvl, items)
		if len(nodes) == 1 {
			root, err := t.pool.Fetch(t.id(t.root), buffer.ModeWrite)
			if err != nil {
				return err
			}
			defer t.pool.Unpin(root, false)
			return t.pool.ChangeImages(0, []*buffer.Page{root}, [][]byte{nodes[0].image()})
		}
		// firsts[i] is the smallest entry under node i, its separator above.
		firsts := make([][]byte, 0, len(nodes))
		k := 0
		for i := range nodes {
			if lvl == 0 {
				firsts = append(firsts, items[k])
				k += len(nodes[i].items)
			} else {
				firsts = append(firsts, sepOf(items[k]))
				k += len(nodes[i].items) + 1
			}
		}
		up := make([][]byte, len(nodes))
		pg, err := t.pool.NewPage(t.FileID)
		if err != nil {
			return err
		}
		for i := range nodes {
			var next *buffer.Page
			if i+1 < len(nodes) {
				if next, err = t.pool.NewPage(t.FileID); err != nil {
					t.pool.Unpin(pg, false)
					return err
				}
				nodes[i].link(next.ID.Page)
			}
			up[i] = makeItem(firsts[i], pg.ID.Page)
			err = t.pool.ChangeImages(0, []*buffer.Page{pg}, [][]byte{nodes[i].image()})
			t.pool.Unpin(pg, false)
			if err != nil {
				if next != nil {
					t.pool.Unpin(next, false)
				}
				return err
			}
			pg = next
		}
		items = up
	}
}

// Check verifies the structure of the whole tree: order, separators, levels
// and sibling links. It returns the number of entries. For tests.
func (t *BTree) Check() (int, error) {
	count := 0
	var leaves []uint32
	var siblings []uint32
	var walk func(page uint32, want int, lo, hi []byte) error
	walk = func(page uint32, want int, lo, hi []byte) error {
		pg, err := t.pool.Fetch(t.id(page), buffer.ModeRead)
		if err != nil {
			return err
		}
		n := readNode(pg.Data)
		leaf := isLeaf(pg.Data)
		t.pool.Unpin(pg, false)
		if want >= 0 && int(n.level) != want || leaf != (n.level == 0) {
			return fmt.Errorf("page %d has level %d, want %d", page, n.level, want)
		}
		prev := lo
		for i, it := range n.items {
			k := it
			if !leaf {
				k = sepOf(it)
			}
			if prev != nil && (bytes.Compare(k, prev) < 0 || i > 0 && bytes.Equal(k, prev)) || hi != nil && bytes.Compare(k, hi) >= 0 {
				return fmt.Errorf("page %d item %d is out of order", page, i)
			}
			prev = k
		}
		if leaf {
			count += len(n.items)
			leaves, siblings = append(leaves, page), append(siblings, n.special)
			return nil
		}
		for i := -1; i < len(n.items); i++ {
			child, clo, chi := n.special, lo, hi
			if i >= 0 {
				child, clo = childOf(n.items[i]), sepOf(n.items[i])
			}
			if i+1 < len(n.items) {
				chi = sepOf(n.items[i+1])
			}
			if err := walk(child, int(n.level)-1, clo, chi); err != nil {
				return err
			}
		}
		return nil
	}
	if err := walk(t.root, -1, nil, nil); err != nil {
		return 0, err
	}
	for i := range leaves {
		want := uint32(0)
		if i+1 < len(leaves) {
			want = leaves[i+1]
		}
		if siblings[i] != want {
			return 0, fmt.Errorf("leaf %d links to %d, want %d", leaves[i], siblings[i], want)
		}
	}
	return count, nil
}

var _ BTreeIndex = (*BTree)(nil)
