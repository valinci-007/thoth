package exec

import (
	"thoth/internal/access"
	"thoth/internal/binder"
	"thoth/internal/planner"
)

// indexScan reads the visible rows whose indexed column lies in a range. The
// bounds may refer to an outer row (index nested-loop join).
type indexScan struct {
	ctx   *Context
	plan  *planner.IndexScan
	outer []access.Value
	it    access.EntryIterator
	alloc rowAlloc
}

func (s *indexScan) Open() error {
	s.it = nil
	bound := func(e binder.Expr) (key []byte, null bool, err error) {
		if e == nil {
			return nil, false, nil
		}
		v, err := e.Eval(s.outer)
		if err != nil || v.Null {
			return nil, true, err
		}
		return access.EncodeKey(v), false, nil
	}
	lo, null, err := bound(s.plan.Lo)
	if err != nil || null {
		return err // a comparison with NULL matches nothing
	}
	hi, null, err := bound(s.plan.Hi)
	if err != nil || null {
		return err
	}
	loInc := s.plan.LoInc
	if lo == nil {
		lo, loInc = access.EncodeKey(access.Null(access.TypeNull)), false // skip the NULLs
	}
	s.it = s.plan.Index.Tree.Range(lo, loInc, hi, s.plan.HiInc)
	return nil
}

func (s *indexScan) Next() (Tuple, bool, error) {
	if s.it == nil {
		return Tuple{}, false, nil
	}
	cols := s.plan.Table.Cols
	for {
		_, rid, ok, err := s.it.Next()
		if err != nil || !ok {
			return Tuple{}, false, err
		}
		if err := s.ctx.Txn.Err(); err != nil {
			return Tuple{}, false, err
		}
		row := s.alloc.get(len(cols))
		visible, err := s.plan.Table.Heap.View(s.ctx.Txn, rid, func(b []byte) error { return access.DecodeTuple(cols, b, row) })
		if err != nil {
			return Tuple{}, false, err
		}
		if visible {
			return Tuple{Vals: row, RID: rid}, true, nil
		}
	}
}

func (s *indexScan) Close() error   { s.it = nil; return nil }
func (s *indexScan) Schema() Schema { return tableSchema(s.plan.Table.Cols) }
