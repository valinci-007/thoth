package exec

import (
	"thoth/internal/access"
	"thoth/internal/binder"
	"thoth/internal/errs"
)

// hashAggregate groups its input in a hash table and returns one row per
// group, in the order the groups first appeared. Without keys there is always
// exactly one group, even for no input.
type hashAggregate struct {
	child  Operator
	keys   []binder.Expr
	aggs   []*binder.Agg
	groups []*group
	i      int
}

type group struct {
	keys []access.Value
	accs []accumulator
}

// accumulator is the running state of one aggregate. NULL inputs are skipped.
type accumulator struct {
	n    int64   // values seen
	sumI int64   // SUM of INT
	sumF float64 // SUM of DOUBLE, AVG
	best access.Value
}

func (h *hashAggregate) Open() error {
	h.groups, h.i = nil, 0
	if err := h.child.Open(); err != nil {
		return err
	}
	index := map[string]*group{}
	add := func(id string, keys []access.Value) *group {
		g := &group{keys: keys, accs: make([]accumulator, len(h.aggs))}
		index[id] = g
		h.groups = append(h.groups, g)
		return g
	}
	if len(h.keys) == 0 {
		add("", nil)
	}
	keys := make([]access.Value, len(h.keys))
	var id []byte
	for {
		t, ok, err := h.child.Next()
		if err != nil {
			return err
		}
		if !ok {
			return nil
		}
		id = id[:0]
		for i, k := range h.keys {
			if keys[i], err = k.Eval(t.Vals); err != nil {
				return err
			}
			id = append(id, access.EncodeKey(keys[i])...) // prefix-free, so ids cannot collide
		}
		g := index[string(id)]
		if g == nil {
			g = add(string(id), append([]access.Value(nil), keys...))
		}
		for i, a := range h.aggs {
			if err := g.accs[i].add(a, t.Vals); err != nil {
				return err
			}
		}
	}
}

func (c *accumulator) add(a *binder.Agg, row []access.Value) error {
	if a.Arg == nil { // COUNT(*)
		c.n++
		return nil
	}
	v, err := a.Arg.Eval(row)
	if err != nil || v.Null {
		return err
	}
	c.n++
	switch a.Func {
	case "sum", "avg":
		if v.Type == access.TypeDouble {
			c.sumF += v.F
			return nil
		}
		if a.Func == "avg" {
			c.sumF += float64(v.I)
			return nil
		}
		s := c.sumI + v.I
		if (s > c.sumI) != (v.I > 0) {
			return errs.New(errs.NumericOutOfRange, "sum is out of range for INT")
		}
		c.sumI = s
	case "min":
		if c.n == 1 || access.Compare(v, c.best) < 0 {
			c.best = v
		}
	case "max":
		if c.n == 1 || access.Compare(v, c.best) > 0 {
			c.best = v
		}
	}
	return nil
}

func (c *accumulator) result(a *binder.Agg) access.Value {
	if a.Func == "count" {
		return access.Int(c.n)
	}
	if c.n == 0 {
		return access.Null(a.Type())
	}
	switch a.Func {
	case "avg":
		return access.Double(c.sumF / float64(c.n))
	case "sum":
		if a.Type() == access.TypeDouble {
			return access.Double(c.sumF)
		}
		return access.Int(c.sumI)
	}
	return c.best
}

func (h *hashAggregate) Next() (Tuple, bool, error) {
	if h.i >= len(h.groups) {
		return Tuple{}, false, nil
	}
	g := h.groups[h.i]
	h.i++
	row := append(make([]access.Value, 0, len(h.keys)+len(h.aggs)), g.keys...)
	for i, a := range h.aggs {
		row = append(row, g.accs[i].result(a))
	}
	return Tuple{Vals: row}, true, nil
}

func (h *hashAggregate) Close() error { h.groups = nil; return h.child.Close() }

func (h *hashAggregate) Schema() Schema {
	var s Schema
	for _, k := range h.keys {
		s = append(s, SchemaCol{k.String(), k.Type()})
	}
	for _, a := range h.aggs {
		s = append(s, SchemaCol{a.String(), a.Type()})
	}
	return s
}
