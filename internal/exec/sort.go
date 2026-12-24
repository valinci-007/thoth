package exec

import (
	"sort"

	"thoth/internal/access"
	"thoth/internal/binder"
	"thoth/internal/errs"
)

// sortOp reads its whole input into memory and returns it in order. NULLs
// sort first, and rows with equal keys keep their input order.
type sortOp struct {
	ctx   *Context
	child Operator
	keys  []binder.OrderKey
	rows  []sortRow
	i     int
}

type sortRow struct {
	t    Tuple
	keys []access.Value
}

func (s *sortOp) Open() error {
	s.rows, s.i = nil, 0
	if err := s.child.Open(); err != nil {
		return err
	}
	used := 0
	for {
		t, ok, err := s.child.Next()
		if err != nil {
			return err
		}
		if !ok {
			break
		}
		r := sortRow{t, make([]access.Value, len(s.keys))}
		for i, k := range s.keys {
			if r.keys[i], err = k.Expr.Eval(t.Vals); err != nil {
				return err
			}
		}
		if used += rowSize(t.Vals) + rowSize(r.keys); used > s.ctx.SortMem {
			return errs.New(errs.OutOfMemory, "sort needs more than sort_mem_mb = %d MB", s.ctx.SortMem>>20)
		}
		s.rows = append(s.rows, r)
	}
	sort.SliceStable(s.rows, func(i, j int) bool {
		for k := range s.keys {
			if c := access.CompareNullsFirst(s.rows[i].keys[k], s.rows[j].keys[k]); c != 0 {
				return (c < 0) != s.keys[k].Desc
			}
		}
		return false
	})
	return nil
}

func (s *sortOp) Next() (Tuple, bool, error) {
	if s.i >= len(s.rows) {
		return Tuple{}, false, nil
	}
	s.i++
	return s.rows[s.i-1].t, true, nil
}

func (s *sortOp) Close() error   { s.rows = nil; return s.child.Close() }
func (s *sortOp) Schema() Schema { return s.child.Schema() }
