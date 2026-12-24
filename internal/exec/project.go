package exec

import "thoth/internal/binder"

// project computes the output columns.
type project struct {
	child Operator
	items []binder.Expr
	names []string
	alloc rowAlloc
}

func (p *project) Open() error { return p.child.Open() }

func (p *project) Next() (Tuple, bool, error) {
	t, ok, err := p.child.Next()
	if err != nil || !ok {
		return Tuple{}, false, err
	}
	row := p.alloc.get(len(p.items))
	for i, e := range p.items {
		if row[i], err = e.Eval(t.Vals); err != nil {
			return Tuple{}, false, err
		}
	}
	return Tuple{Vals: row}, true, nil
}

func (p *project) Close() error { return p.child.Close() }

func (p *project) Schema() Schema {
	s := make(Schema, len(p.items))
	for i, e := range p.items {
		s[i] = SchemaCol{p.names[i], e.Type()}
	}
	return s
}
