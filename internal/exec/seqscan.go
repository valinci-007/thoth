package exec

import (
	"thoth/internal/access"
	"thoth/internal/catalog"
)

// seqScan reads every visible row of a table.
type seqScan struct {
	ctx   *Context
	table *catalog.TableInfo
	it    access.TupleIterator
	alloc rowAlloc
}

func (s *seqScan) Open() error {
	s.it = s.table.Heap.Scan(s.ctx.Txn)
	return nil
}

func (s *seqScan) Next() (Tuple, bool, error) {
	rid, b, ok, err := s.it.Next()
	if err != nil || !ok {
		return Tuple{}, false, err
	}
	row := s.alloc.get(len(s.table.Cols))
	if err := access.DecodeTuple(s.table.Cols, b, row); err != nil {
		return Tuple{}, false, err
	}
	return Tuple{Vals: row, RID: rid}, true, nil
}

func (s *seqScan) Close() error   { s.it = nil; return nil }
func (s *seqScan) Schema() Schema { return tableSchema(s.table.Cols) }

// viewScan produces the rows of a system view.
type viewScan struct {
	table *catalog.TableInfo
	rows  [][]access.Value
}

func (s *viewScan) Open() error { s.rows = s.table.Rows(); return nil }

func (s *viewScan) Next() (Tuple, bool, error) {
	if len(s.rows) == 0 {
		return Tuple{}, false, nil
	}
	r := s.rows[0]
	s.rows = s.rows[1:]
	return Tuple{Vals: r}, true, nil
}

func (s *viewScan) Close() error   { s.rows = nil; return nil }
func (s *viewScan) Schema() Schema { return tableSchema(s.table.Cols) }
