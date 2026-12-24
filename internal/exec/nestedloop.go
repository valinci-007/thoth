package exec

import (
	"thoth/internal/access"
	"thoth/internal/binder"
)

// nestedLoopJoin pairs every outer row with every inner row. The inner rows
// are kept in memory after the first pass; if they need more than sort_mem_mb,
// the inner side is read again for each outer row instead.
type nestedLoopJoin struct {
	ctx          *Context
	outer, inner Operator
	conds        []binder.Expr

	cache     [][]access.Value
	cached    bool // cache holds the whole inner side
	giveUp    bool // the inner side is too big to cache
	used      int
	innerOpen bool

	cur   Tuple
	have  bool
	i     int
	alloc rowAlloc
}

func (j *nestedLoopJoin) Open() error {
	j.cache, j.cached, j.giveUp, j.used, j.have = nil, false, false, 0, false
	return j.outer.Open()
}

func (j *nestedLoopJoin) Next() (Tuple, bool, error) {
	for {
		if !j.have {
			t, ok, err := j.outer.Next()
			if err != nil || !ok {
				return Tuple{}, false, err
			}
			if err := j.ctx.Txn.Err(); err != nil {
				return Tuple{}, false, err
			}
			j.cur, j.have, j.i = t, true, 0
			if !j.cached {
				if err := j.closeInner(); err != nil {
					return Tuple{}, false, err
				}
				if err := j.inner.Open(); err != nil {
					return Tuple{}, false, err
				}
				j.innerOpen = true
			}
		}
		in, ok, err := j.nextInner()
		if err != nil {
			return Tuple{}, false, err
		}
		if !ok {
			j.have = false
			continue
		}
		row := join(&j.alloc, j.cur.Vals, in)
		if ok, err := allTrue(j.conds, row); err != nil {
			return Tuple{}, false, err
		} else if ok {
			j.alloc.keep()
			return Tuple{Vals: row}, true, nil
		}
	}
}

func (j *nestedLoopJoin) nextInner() ([]access.Value, bool, error) {
	if j.cached {
		if j.i >= len(j.cache) {
			return nil, false, nil
		}
		j.i++
		return j.cache[j.i-1], true, nil
	}
	t, ok, err := j.inner.Next()
	if err != nil {
		return nil, false, err
	}
	if !ok {
		j.cached = !j.giveUp
		return nil, false, nil
	}
	if !j.giveUp {
		if j.used += rowSize(t.Vals); j.used > j.ctx.SortMem {
			j.giveUp, j.cache = true, nil
		} else {
			j.cache = append(j.cache, t.Vals)
		}
	}
	return t.Vals, true, nil
}

func (j *nestedLoopJoin) closeInner() error {
	if !j.innerOpen {
		return nil
	}
	j.innerOpen = false
	return j.inner.Close()
}

func (j *nestedLoopJoin) Close() error {
	j.cache = nil
	err := j.closeInner()
	if oerr := j.outer.Close(); err == nil {
		err = oerr
	}
	return err
}

func (j *nestedLoopJoin) Schema() Schema {
	o := j.outer.Schema()
	return append(o[:len(o):len(o)], j.inner.Schema()...)
}

// join builds the joined row in scratch space; it stays there only if the
// caller keeps it.
func join(a *rowAlloc, l, r []access.Value) []access.Value {
	row := a.peek(len(l) + len(r))
	copy(row, l)
	copy(row[len(l):], r)
	return row
}
