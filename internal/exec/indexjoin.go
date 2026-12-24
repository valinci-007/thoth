package exec

import (
	"thoth/internal/binder"
)

// indexJoin looks up the matching inner rows of each outer row through an
// index on the inner table.
type indexJoin struct {
	outer Operator
	inner *indexScan
	conds []binder.Expr
	cur   Tuple
	have  bool
	alloc rowAlloc
}

func (j *indexJoin) Open() error { j.have = false; return j.outer.Open() }

func (j *indexJoin) Next() (Tuple, bool, error) {
	for {
		if !j.have {
			t, ok, err := j.outer.Next()
			if err != nil || !ok {
				return Tuple{}, false, err
			}
			j.cur, j.have = t, true
			j.inner.outer = t.Vals
			if err := j.inner.Open(); err != nil {
				return Tuple{}, false, err
			}
		}
		in, ok, err := j.inner.Next()
		if err != nil {
			return Tuple{}, false, err
		}
		if !ok {
			j.have = false
			continue
		}
		row := join(&j.alloc, j.cur.Vals, in.Vals)
		if ok, err := allTrue(j.conds, row); err != nil {
			return Tuple{}, false, err
		} else if ok {
			j.alloc.keep()
			return Tuple{Vals: row}, true, nil
		}
	}
}

func (j *indexJoin) Close() error {
	j.inner.Close()
	return j.outer.Close()
}

func (j *indexJoin) Schema() Schema {
	o := j.outer.Schema()
	return append(o[:len(o):len(o)], j.inner.Schema()...)
}
