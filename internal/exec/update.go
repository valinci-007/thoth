package exec

import (
	"thoth/internal/access"
	"thoth/internal/binder"
	"thoth/internal/storage"
)

// update deletes the old version of each row and inserts a new one. It
// collects all target rows before changing any, or the scan could meet the
// new versions and update them again.
type update struct {
	dml
	sets []binder.Set
}

func (o *update) Next() (Tuple, bool, error) {
	return o.finish(func() (int64, error) {
		type change struct {
			rid   storage.RecordID
			tuple []byte
		}
		var changes []change
		row := make([]access.Value, len(o.table.Cols))
		for {
			t, ok, err := o.child.Next()
			if err != nil {
				return 0, err
			}
			if !ok {
				break
			}
			copy(row, t.Vals)
			for _, s := range o.sets { // every SET sees the old values
				if row[s.Col], err = s.Expr.Eval(t.Vals); err != nil {
					return 0, err
				}
			}
			tuple, err := access.EncodeTuple(o.table.Cols, row)
			if err != nil {
				return 0, err
			}
			changes = append(changes, change{t.RID, tuple})
		}
		for _, c := range changes {
			if err := o.table.Heap.MarkDeleted(o.ctx.Txn, c.rid); err != nil {
				return 0, err
			}
			if err := access.DecodeTuple(o.table.Cols, c.tuple, row); err != nil {
				return 0, err
			}
			if err := o.insertRow(row, c.tuple); err != nil {
				return 0, err
			}
		}
		return int64(len(changes)), nil
	})
}
