// Package binder resolves names and types: it turns the parser's syntax tree
// into bound statements whose expressions can be evaluated.
package binder

import (
	"math"
	"strings"

	"thoth/internal/access"
	"thoth/internal/errs"
)

// Expr is a bound expression with a known result type.
type Expr interface {
	Type() access.Type
	Eval(row []access.Value) (access.Value, error)
	String() string
}

// GroupTab is the table index of columns that refer to the output of the
// aggregate step (group keys, then aggregate results).
const GroupTab = -1

// Col reads one column of the input row. Tab and Idx say which column it is;
// the planner fills in Off, its position in the row at that point of the plan.
type Col struct {
	Tab, Idx int
	Off      int
	Typ      access.Type
	Name     string
}

func (c *Col) Type() access.Type                             { return c.Typ }
func (c *Col) Eval(row []access.Value) (access.Value, error) { return row[c.Off], nil }
func (c *Col) String() string                                { return c.Name }

// Const is a constant.
type Const struct{ V access.Value }

func (c *Const) Type() access.Type                         { return c.V.Type }
func (c *Const) Eval([]access.Value) (access.Value, error) { return c.V, nil }
func (c *Const) String() string                            { return c.V.String() }

// Cast converts INT to DOUBLE, the only implicit conversion.
type Cast struct{ X Expr }

func (c *Cast) Type() access.Type { return access.TypeDouble }
func (c *Cast) Eval(row []access.Value) (access.Value, error) {
	v, err := c.X.Eval(row)
	if err != nil || v.Null {
		return access.Null(access.TypeDouble), err
	}
	return access.Double(float64(v.I)), nil
}
func (c *Cast) String() string { return c.X.String() }

// Arith is + - * / on two operands of the same numeric type.
type Arith struct {
	Op   byte
	L, R Expr
}

func (a *Arith) Type() access.Type { return a.L.Type() }
func (a *Arith) Eval(row []access.Value) (access.Value, error) {
	l, err := a.L.Eval(row)
	if err != nil {
		return l, err
	}
	r, err := a.R.Eval(row)
	if err != nil {
		return r, err
	}
	if l.Null || r.Null {
		return access.Null(a.Type()), nil
	}
	if l.Type == access.TypeDouble {
		switch a.Op {
		case '+':
			return access.Double(l.F + r.F), nil
		case '-':
			return access.Double(l.F - r.F), nil
		case '*':
			return access.Double(l.F * r.F), nil
		}
		if r.F == 0 {
			return l, errs.New(errs.DivisionByZero, "division by zero")
		}
		return access.Double(l.F / r.F), nil
	}
	x, y := l.I, r.I
	var z int64
	ok := true
	switch a.Op {
	case '+':
		z = x + y
		ok = (z > x) == (y > 0)
	case '-':
		z = x - y
		ok = (z < x) == (y > 0)
	case '*':
		z = x * y
		ok = x == 0 || z/x == y && !(x == -1 && y == math.MinInt64)
	case '/':
		if y == 0 {
			return l, errs.New(errs.DivisionByZero, "division by zero")
		}
		if y == -1 && x == math.MinInt64 {
			ok = false
		} else {
			z = x / y
		}
	}
	if !ok {
		return l, errs.New(errs.NumericOutOfRange, "INT result is out of range")
	}
	return access.Int(z), nil
}
func (a *Arith) String() string {
	return "(" + a.L.String() + " " + string(a.Op) + " " + a.R.String() + ")"
}

// Neg is unary minus.
type Neg struct{ X Expr }

func (n *Neg) Type() access.Type { return n.X.Type() }
func (n *Neg) Eval(row []access.Value) (access.Value, error) {
	v, err := n.X.Eval(row)
	if err != nil || v.Null {
		return v, err
	}
	if v.Type == access.TypeDouble {
		return access.Double(-v.F), nil
	}
	if v.I == math.MinInt64 {
		return v, errs.New(errs.NumericOutOfRange, "INT result is out of range")
	}
	return access.Int(-v.I), nil
}
func (n *Neg) String() string { return "-" + n.X.String() }

// Cmp compares two operands of the same type. NULL operands give NULL.
type Cmp struct {
	Op   string // = <> < <= > >=
	L, R Expr
}

func (c *Cmp) Type() access.Type { return access.TypeBool }
func (c *Cmp) Eval(row []access.Value) (access.Value, error) {
	l, err := c.L.Eval(row)
	if err != nil {
		return l, err
	}
	r, err := c.R.Eval(row)
	if err != nil {
		return r, err
	}
	if l.Null || r.Null {
		return access.Null(access.TypeBool), nil
	}
	n := access.Compare(l, r)
	switch c.Op {
	case "=":
		return access.Bool(n == 0), nil
	case "<>":
		return access.Bool(n != 0), nil
	case "<":
		return access.Bool(n < 0), nil
	case "<=":
		return access.Bool(n <= 0), nil
	case ">":
		return access.Bool(n > 0), nil
	}
	return access.Bool(n >= 0), nil
}
func (c *Cmp) String() string { return c.L.String() + " " + c.Op + " " + c.R.String() }

// Logic is AND or OR with SQL's three-valued logic.
type Logic struct {
	Or   bool
	L, R Expr
}

func (g *Logic) Type() access.Type { return access.TypeBool }
func (g *Logic) Eval(row []access.Value) (access.Value, error) {
	l, err := g.L.Eval(row)
	if err != nil {
		return l, err
	}
	if !l.Null && (l.I != 0) == g.Or {
		return l, nil // true OR x, false AND x
	}
	r, err := g.R.Eval(row)
	if err != nil {
		return r, err
	}
	if !r.Null && (r.I != 0) == g.Or {
		return r, nil
	}
	if l.Null || r.Null {
		return access.Null(access.TypeBool), nil
	}
	return access.Bool(!g.Or), nil
}
func (g *Logic) String() string {
	op := " AND "
	if g.Or {
		op = " OR "
	}
	return "(" + g.L.String() + op + g.R.String() + ")"
}

// Not is NOT x.
type Not struct{ X Expr }

func (n *Not) Type() access.Type { return access.TypeBool }
func (n *Not) Eval(row []access.Value) (access.Value, error) {
	v, err := n.X.Eval(row)
	if err != nil || v.Null {
		return v, err
	}
	return access.Bool(v.I == 0), nil
}
func (n *Not) String() string { return "NOT (" + n.X.String() + ")" }

// IsNull is x IS [NOT] NULL.
type IsNull struct {
	X   Expr
	Neg bool
}

func (n *IsNull) Type() access.Type { return access.TypeBool }
func (n *IsNull) Eval(row []access.Value) (access.Value, error) {
	v, err := n.X.Eval(row)
	if err != nil {
		return v, err
	}
	return access.Bool(v.Null != n.Neg), nil
}
func (n *IsNull) String() string {
	if n.Neg {
		return n.X.String() + " IS NOT NULL"
	}
	return n.X.String() + " IS NULL"
}

// Agg is an aggregate call: COUNT, SUM, MIN, MAX or AVG. A nil Arg is
// COUNT(*). It is never evaluated directly: the binder replaces it with a Col
// that reads the aggregate step's output.
type Agg struct {
	Func string // lower case
	Arg  Expr
}

func (a *Agg) Type() access.Type {
	switch a.Func {
	case "count":
		return access.TypeInt
	case "avg":
		return access.TypeDouble
	}
	return a.Arg.Type()
}
func (a *Agg) Eval([]access.Value) (access.Value, error) {
	return access.Value{}, errs.New(errs.Internal, "aggregate evaluated outside an aggregate step")
}
func (a *Agg) String() string {
	if a.Arg == nil {
		return a.Func + "(*)"
	}
	return a.Func + "(" + a.Arg.String() + ")"
}

// Map rebuilds an expression bottom-up, replacing every node x by f(x). Nodes
// are copied, never changed in place.
func Map(e Expr, f func(Expr) Expr) Expr {
	switch x := e.(type) {
	case *Cast:
		e = &Cast{Map(x.X, f)}
	case *Arith:
		e = &Arith{x.Op, Map(x.L, f), Map(x.R, f)}
	case *Neg:
		e = &Neg{Map(x.X, f)}
	case *Cmp:
		e = &Cmp{x.Op, Map(x.L, f), Map(x.R, f)}
	case *Logic:
		e = &Logic{x.Or, Map(x.L, f), Map(x.R, f)}
	case *Not:
		e = &Not{Map(x.X, f)}
	case *IsNull:
		e = &IsNull{Map(x.X, f), x.Neg}
	case *Agg:
		if x.Arg != nil {
			e = &Agg{x.Func, Map(x.Arg, f)}
		}
	}
	return f(e)
}

// Tables adds the table index of every column in e to set.
func Tables(e Expr, set map[int]bool) {
	Map(e, func(x Expr) Expr {
		if c, ok := x.(*Col); ok {
			set[c.Tab] = true
		}
		return x
	})
}

// Conjuncts splits e at its top-level ANDs.
func Conjuncts(e Expr) []Expr {
	if g, ok := e.(*Logic); ok && !g.Or {
		return append(Conjuncts(g.L), Conjuncts(g.R)...)
	}
	return []Expr{e}
}

// JoinConjuncts renders a list of conditions for EXPLAIN.
func JoinConjuncts(es []Expr) string {
	var s []string
	for _, e := range es {
		s = append(s, e.String())
	}
	return strings.Join(s, " AND ")
}

// fold evaluates an expression whose operands are all constants. An
// expression that fails is left as it is, so the error appears only if the
// statement really evaluates it.
func fold(e Expr, operands ...Expr) Expr {
	for _, o := range operands {
		if _, ok := o.(*Const); !ok {
			return e
		}
	}
	v, err := e.Eval(nil)
	if err != nil {
		return e
	}
	v.Type = e.Type()
	return &Const{v}
}
