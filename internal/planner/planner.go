package planner

import (
	"thoth/internal/binder"
	"thoth/internal/catalog"
	"thoth/internal/errs"
)

// layout maps a table index to the offset of its first column in the row at
// one point of the plan.
type layout map[int]int

// resolve fills in the row offsets of an expression's columns.
func (l layout) resolve(e binder.Expr) binder.Expr {
	return binder.Map(e, func(x binder.Expr) binder.Expr {
		c, ok := x.(*binder.Col)
		if !ok {
			return x
		}
		base, ok := l[c.Tab]
		if !ok {
			panic("planner: column " + c.Name + " is not available here")
		}
		r := *c
		r.Off = base + c.Idx
		return &r
	})
}

func (l layout) resolveAll(es []binder.Expr) []binder.Expr {
	out := make([]binder.Expr, len(es))
	for i, e := range es {
		out[i] = l.resolve(e)
	}
	return out
}

// Plan builds the physical plan of a bound statement.
func Plan(s binder.Statement) (Node, error) {
	switch s := s.(type) {
	case *binder.Select:
		return planSelect(s)
	case *binder.Insert:
		return &Insert{&Values{s.Rows}, s.Table}, nil
	case *binder.Update:
		child := scanTable(s.Table, 0, s.Conds)
		sets := make([]binder.Set, len(s.Sets))
		for i, x := range s.Sets {
			sets[i] = binder.Set{Col: x.Col, Expr: layout{0: 0}.resolve(x.Expr)}
		}
		return &Update{child, s.Table, sets}, nil
	case *binder.Delete:
		return &Delete{scanTable(s.Table, 0, s.Conds), s.Table}, nil
	}
	return nil, errs.New(errs.Internal, "cannot plan %T", s)
}

// scanTable reads one table, applying the conditions that touch only it.
func scanTable(t *catalog.TableInfo, tab int, conds []binder.Expr) Node {
	conds = layout{tab: 0}.resolveAll(conds)
	var n Node = &SeqScan{t}
	if t.Rows != nil {
		n = &ViewScan{t}
	}
	if len(conds) > 0 {
		n = &Filter{n, conds}
	}
	return n
}

func planSelect(s *binder.Select) (Node, error) {
	var n Node
	var at layout
	if s.Grouped {
		return nil, errs.New(errs.NotSupported, "aggregates are not supported yet")
	}
	switch len(s.Tables) {
	case 0:
		n, at = &Values{Rows: [][]binder.Expr{{}}}, layout{}
		if len(s.Conds) > 0 {
			n = &Filter{n, s.Conds}
		}
	case 1:
		n, at = scanTable(s.Tables[0].Info, 0, s.Conds), layout{0: 0}
	default:
		return nil, errs.New(errs.NotSupported, "joins are not supported yet")
	}
	if len(s.OrderBy) > 0 {
		keys := make([]binder.OrderKey, len(s.OrderBy))
		for i, k := range s.OrderBy {
			keys[i] = binder.OrderKey{Expr: at.resolve(k.Expr), Desc: k.Desc}
		}
		n = &Sort{n, keys}
	}
	if s.Limit != nil {
		n = &Limit{n, *s.Limit}
	}
	return &Project{n, at.resolveAll(s.Items), s.Names}, nil
}
