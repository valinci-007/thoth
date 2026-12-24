package access

import "sync"

// freeSpaceMap remembers how many bytes an insert can use on each page of a
// file. It lives in memory only. The array is the leaf level of a max-tree,
// so finding a page with enough room takes O(log pages).
type freeSpaceMap struct {
	mu   sync.Mutex
	size int      // leaves (a power of two)
	tree []uint16 // tree[1] is the root, leaves start at tree[size]
}

func newFreeSpaceMap() *freeSpaceMap { return &freeSpaceMap{size: 64, tree: make([]uint16, 128)} }

func (m *freeSpaceMap) set(page uint32, free int) {
	m.mu.Lock()
	defer m.mu.Unlock()
	p := int(page)
	if p >= m.size {
		old, oldSize := m.tree, m.size
		for p >= m.size {
			m.size *= 2
		}
		m.tree = make([]uint16, 2*m.size)
		copy(m.tree[m.size:], old[oldSize:])
		for i := m.size - 1; i > 0; i-- {
			m.tree[i] = max(m.tree[2*i], m.tree[2*i+1])
		}
	}
	i := m.size + p
	m.tree[i] = uint16(max(free, 0))
	for i >>= 1; i > 0; i >>= 1 {
		v := max(m.tree[2*i], m.tree[2*i+1])
		if m.tree[i] == v {
			break
		}
		m.tree[i] = v
	}
}

// find returns the lowest page with at least need bytes, or ok = false.
func (m *freeSpaceMap) find(need int) (page uint32, ok bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if int(m.tree[1]) < need {
		return 0, false
	}
	i := 1
	for i < m.size {
		i *= 2
		if int(m.tree[i]) < need {
			i++
		}
	}
	return uint32(i - m.size), true
}
