package exec

import "thoth/internal/access"

// insert stores the child's rows.
type insert struct{ dml }

func (o *insert) Next() (Tuple, bool, error) {
	return o.finish(func() (int64, error) {
		n := int64(0)
		for {
			t, ok, err := o.child.Next()
			if err != nil || !ok {
				return n, err
			}
			tuple, err := access.EncodeTuple(o.table.Cols, t.Vals)
			if err != nil {
				return n, err
			}
			if err := o.insertRow(t.Vals, tuple); err != nil {
				return n, err
			}
			n++
		}
	})
}
