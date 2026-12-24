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
	var n Node
	if t.Rows != nil {
		n = &ViewScan{t}
	} else if ix, rest := pickIndex(t, conds); ix != nil {
		n, conds = ix, rest
	} else {
		n = &SeqScan{t}
	}
	if len(conds) > 0 {
		n = &Filter{n, conds}
	}
	return n
}

var flipped = map[string]string{"=": "=", "<": ">", "<=": ">=", ">": "<", ">=": "<="}

// columnBound recognizes "column op constant" in either order.
func columnBound(e binder.Expr) (col int, op string, bound binder.Expr) {
	c, ok := e.(*binder.Cmp)
	if !ok || flipped[c.Op] == "" {
		return -1, "", nil
	}
	if l, ok := c.L.(*binder.Col); ok {
		if r, ok := c.R.(*binder.Const); ok && !r.V.Null {
			return l.Idx, c.Op, r
		}
	}
	if r, ok := c.R.(*binder.Col); ok {
		if l, ok := c.L.(*binder.Const); ok && !l.V.Null {
			return r.Idx, flipped[c.Op], l
		}
	}
	return -1, "", nil
}

// pickIndex chooses an index for the conditions, if one fits: an equality on
// a unique index first, then any equality, then a range closed on both sides,
// then an open one. It returns the conditions the index does not cover.
func pickIndex(t *catalog.TableInfo, conds []binder.Expr) (*IndexScan, []binder.Expr) {
	var best *IndexScan
	var bestRest []binder.Expr
	bestScore := 0
	for _, ix := range t.Indexes {
		s, rest := matchIndex(t, ix, conds)
		score := 0
		switch {
		case s.Lo != nil && s.Lo == s.Hi && ix.Unique:
			score = 4
		case s.Lo != nil && s.Lo == s.Hi:
			score = 3
		case s.Lo != nil && s.Hi != nil:
			score = 2
		case s.Lo != nil || s.Hi != nil:
			score = 1
		}
		if score > bestScore {
			best, bestRest, bestScore = s, rest, score
		}
	}
	return best, bestRest
}

func matchIndex(t *catalog.TableInfo, ix *catalog.IndexInfo, conds []binder.Expr) (*IndexScan, []binder.Expr) {
	s := &IndexScan{Table: t, Index: ix}
	for i, c := range conds {
		if col, op, bound := columnBound(c); col == ix.Col && op == "=" {
			s.Lo, s.Hi, s.LoInc, s.HiInc = bound, bound, true, true
			return s, append(conds[:i:i], conds[i+1:]...)
		}
	}
	var rest []binder.Expr
	for _, c := range conds {
		col, op, bound := columnBound(c)
		switch {
		case col == ix.Col && op[0] == '>' && s.Lo == nil:
			s.Lo, s.LoInc = bound, op == ">="
		case col == ix.Col && op[0] == '<' && s.Hi == nil:
			s.Hi, s.HiInc = bound, op == "<="
		default:
			rest = append(rest, c)
		}
	}
	return s, rest
}

// inOrder reports whether n already yields rows in the order of keys: an
// index scan returns its column in ascending order.
func inOrder(n Node, keys []binder.OrderKey) bool {
	if f, ok := n.(*Filter); ok {
		n = f.Child
	}
	s, ok := n.(*IndexScan)
	if !ok || len(keys) != 1 || keys[0].Desc {
		return false
	}
	c, ok := keys[0].Expr.(*binder.Col)
	return ok && c.Off == s.Index.Col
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
		if !inOrder(n, keys) {
			n = &Sort{n, keys}
		}
	}
	if s.Limit != nil {
		n = &Limit{n, *s.Limit}
	}
	return &Project{n, at.resolveAll(s.Items), s.Names}, nil
}
