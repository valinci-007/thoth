package exec

import (
	"thoth/internal/access"
	"thoth/internal/binder"
)

// values evaluates rows of constant expressions.
type values struct {
	rows [][]binder.Expr
	i    int
}

func (v *values) Open() error { v.i = 0; return nil }

func (v *values) Next() (Tuple, bool, error) {
	if v.i >= len(v.rows) {
		return Tuple{}, false, nil
	}
	es := v.rows[v.i]
	v.i++
	row := make([]access.Value, len(es))
	for i, e := range es {
		var err error
		if row[i], err = e.Eval(nil); err != nil {
			return Tuple{}, false, err
		}
	}
	return Tuple{Vals: row}, true, nil
}

func (v *values) Close() error { return nil }

func (v *values) Schema() Schema {
	var s Schema
	if len(v.rows) > 0 {
		for _, e := range v.rows[0] {
			s = append(s, SchemaCol{"", e.Type()})
		}
	}
	return s
}
