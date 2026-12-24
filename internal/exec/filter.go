package exec

import (
	"thoth/internal/access"
	"thoth/internal/binder"
)

// filter passes on the rows for which every condition is true.
type filter struct {
	child Operator
	conds []binder.Expr
}

func (f *filter) Open() error { return f.child.Open() }

func (f *filter) Next() (Tuple, bool, error) {
	for {
		t, ok, err := f.child.Next()
		if err != nil || !ok {
			return Tuple{}, false, err
		}
		if ok, err := allTrue(f.conds, t.Vals); err != nil {
			return Tuple{}, false, err
		} else if ok {
			return t, true, nil
		}
	}
}

func allTrue(conds []binder.Expr, row []access.Value) (bool, error) {
	for _, c := range conds {
		v, err := c.Eval(row)
		if err != nil {
			return false, err
		}
		if !v.IsTrue() {
			return false, nil
		}
	}
	return true, nil
}

func (f *filter) Close() error   { return f.child.Close() }
func (f *filter) Schema() Schema { return f.child.Schema() }
