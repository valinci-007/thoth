package exec

import "thoth/internal/storage"

// deleteOp marks the child's rows deleted.
type deleteOp struct{ dml }

func (o *deleteOp) Next() (Tuple, bool, error) {
	return o.finish(func() (int64, error) {
		var rids []storage.RecordID
		for {
			t, ok, err := o.child.Next()
			if err != nil {
				return 0, err
			}
			if !ok {
				break
			}
			rids = append(rids, t.RID)
		}
		for _, rid := range rids {
			if err := o.table.Heap.MarkDeleted(o.ctx.Txn, rid); err != nil {
				return 0, err
			}
		}
		return int64(len(rids)), nil
	})
}
