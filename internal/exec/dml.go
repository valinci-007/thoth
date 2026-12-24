package exec

import (
	"thoth/internal/access"
	"thoth/internal/catalog"
	"thoth/internal/errs"
)

// dml is the shared part of Insert, Update and Delete: they do all their work
// on the first Next and return one row, the number of rows affected.
type dml struct {
	ctx   *Context
	child Operator
	table *catalog.TableInfo
	done  bool
}

func (d *dml) Open() error    { d.done = false; return d.child.Open() }
func (d *dml) Close() error   { return d.child.Close() }
func (d *dml) Schema() Schema { return Schema{{"count", access.TypeInt}} }

func (d *dml) finish(run func() (int64, error)) (Tuple, bool, error) {
	if d.done {
		return Tuple{}, false, nil
	}
	d.done = true
	n, err := run()
	if err != nil {
		return Tuple{}, false, err
	}
	return Tuple{Vals: []access.Value{access.Int(n)}}, true, nil
}

// insertRow stores a row version and its index entries, after checking the
// unique indexes.
func (d *dml) insertRow(vals []access.Value, tuple []byte) error {
	t := d.ctx.Txn
	keys := make([][]byte, len(d.table.Indexes))
	hasUnique := false
	for i, ix := range d.table.Indexes {
		keys[i] = access.EncodeKey(vals[ix.Col])
		hasUnique = hasUnique || ix.Unique && !vals[ix.Col].Null
	}
	for {
		if !hasUnique {
			return d.store(tuple, keys)
		}
		// Indexes come in id order for everybody, so these locks cannot
		// deadlock.
		var unlock []func()
		release := func() {
			for _, f := range unlock {
				f()
			}
		}
		var wait uint64
		var err error
		for i, ix := range d.table.Indexes {
			if !ix.Unique || vals[ix.Col].Null {
				continue
			}
			stripe := ix.Tree.LockKey(keys[i])
			unlock = append(unlock, func() { ix.Tree.UnlockKey(stripe) })
			var taken bool
			taken, wait, err = access.CheckUnique(t, d.table.Heap, d.table.Cols, ix.Col, ix.Tree, keys[i])
			if taken {
				err = errs.New(errs.UniqueViolation, "%s = %s already exists (unique index %q)", d.table.Cols[ix.Col].Name, vals[ix.Col], ix.Name)
			}
			if err != nil || wait != 0 {
				break
			}
		}
		if err == nil && wait == 0 {
			err = d.store(tuple, keys)
		}
		release()
		if err != nil || wait == 0 {
			return err
		}
		if err := t.WaitFor(wait); err != nil {
			return err
		}
	}
}

func (d *dml) store(tuple []byte, keys [][]byte) error {
	rid, err := d.table.Heap.Insert(d.ctx.Txn, tuple)
	if err != nil {
		return err
	}
	for i, ix := range d.table.Indexes {
		if err := ix.Tree.Insert(keys[i], rid); err != nil {
			return err
		}
	}
	return nil
}
