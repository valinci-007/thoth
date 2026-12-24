package exec

import (
	"thoth/internal/access"
	"thoth/internal/catalog"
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

// insertRow stores one encoded row version.
func (d *dml) insertRow(vals []access.Value, tuple []byte) error {
	_, err := d.table.Heap.Insert(d.ctx.Txn, tuple)
	return err
}
