package binder

import (
	"fmt"

	"thoth/internal/access"
	"thoth/internal/catalog"
	"thoth/internal/errs"
	"thoth/internal/sql"
)

// Statement is a bound SELECT, INSERT, UPDATE or DELETE.
type Statement interface{ bound() }

// Table is one FROM entry.
type Table struct {
	Info  *catalog.TableInfo
	Alias string
}

// OrderKey is one sort key over the row before projection.
type OrderKey struct {
	Expr Expr
	Desc bool
}

// Select is a bound SELECT. Join conditions and WHERE are one list of
// conjuncts, which is equivalent because all joins are inner. With
// aggregation, Items and OrderBy refer to the aggregate output (GroupTab).
type Select struct {
	Tables  []Table
	Conds   []Expr
	Grouped bool
	GroupBy []Expr
	Aggs    []*Agg
	Items   []Expr
	Names   []string
	OrderBy []OrderKey
	Limit   *int64
}

// Insert is a bound INSERT; every row has one expression per table column.
type Insert struct {
	Table *catalog.TableInfo
	Rows  [][]Expr
}

// Set is one SET clause.
type Set struct {
	Col  int
	Expr Expr
}

// Update is a bound UPDATE.
type Update struct {
	Table *catalog.TableInfo
	Sets  []Set
	Conds []Expr
}

// Delete is a bound DELETE.
type Delete struct {
	Table *catalog.TableInfo
	Conds []Expr
}

func (*Select) bound() {}
func (*Insert) bound() {}
func (*Update) bound() {}
func (*Delete) bound() {}

// Resolver finds a table by name.
type Resolver func(name string) (*catalog.TableInfo, error)

// Bind resolves a statement against the catalog.
func Bind(s sql.Stmt, resolve Resolver) (Statement, error) {
	switch s := s.(type) {
	case *sql.SelectStmt:
		return bindSelect(s, resolve)
	case *sql.InsertStmt:
		return bindInsert(s, resolve)
	case *sql.UpdateStmt:
		return bindUpdate(s, resolve)
	case *sql.DeleteStmt:
		return bindDelete(s, resolve)
	}
	return nil, errs.New(errs.Internal, "cannot bind %T", s)
}

type scope struct {
	tables  []Table
	aggs    bool // aggregate calls allowed here
	inAgg   bool
	sawAggs bool
}

func (sc *scope) column(r *sql.ColumnRef) (Expr, error) {
	var found *Col
	tableSeen := false
	for ti, t := range sc.tables {
		if r.Table != "" && r.Table != t.Alias {
			continue
		}
		tableSeen = true
		i := t.Info.Column(r.Name)
		if i < 0 {
			continue
		}
		if found != nil {
			return nil, errs.New(errs.AmbiguousColumn, "column %q is ambiguous", r.Name)
		}
		name := r.Name
		if len(sc.tables) > 1 {
			name = t.Alias + "." + r.Name
		}
		found = &Col{Tab: ti, Idx: i, Typ: t.Info.Cols[i].Type, Name: name}
	}
	if found != nil {
		return found, nil
	}
	if r.Table != "" && !tableSeen {
		return nil, errs.New(errs.UndefinedTable, "table %q is not in the FROM clause", r.Table)
	}
	if r.Table != "" {
		return nil, errs.New(errs.UndefinedColumn, "column %q does not exist in %q", r.Name, r.Table)
	}
	return nil, errs.New(errs.UndefinedColumn, "column %q does not exist", r.Name)
}

func (sc *scope) expr(e sql.Expr) (Expr, error) {
	switch e := e.(type) {
	case *sql.Literal:
		return &Const{e.Value}, nil
	case *sql.ColumnRef:
		return sc.column(e)
	case *sql.Unary:
		x, err := sc.expr(e.X)
		if err != nil {
			return nil, err
		}
		if e.Op == "NOT" {
			if x, err = asBool(x, "NOT"); err != nil {
				return nil, err
			}
			return fold(&Not{x}, x), nil
		}
		if x.Type() == access.TypeNull {
			x = &Const{access.Null(access.TypeInt)}
		}
		if !numeric(x.Type()) {
			return nil, errs.New(errs.DatatypeMismatch, "cannot negate %s", x.Type())
		}
		return fold(&Neg{x}, x), nil
	case *sql.IsNull:
		x, err := sc.expr(e.X)
		if err != nil {
			return nil, err
		}
		return fold(&IsNull{x, e.Not}, x), nil
	case *sql.Binary:
		return sc.binary(e)
	case *sql.FuncCall:
		return sc.call(e)
	}
	return nil, errs.New(errs.Internal, "cannot bind expression %T", e)
}

func numeric(t access.Type) bool { return t == access.TypeInt || t == access.TypeDouble }

func asBool(e Expr, where string) (Expr, error) {
	switch e.Type() {
	case access.TypeBool:
		return e, nil
	case access.TypeNull:
		return &Const{access.Null(access.TypeBool)}, nil
	}
	return nil, errs.New(errs.DatatypeMismatch, "%s needs a BOOLEAN, not %s", where, e.Type())
}

func toDouble(e Expr) Expr {
	if e.Type() == access.TypeInt {
		return fold(&Cast{e}, e)
	}
	return e
}

// unify gives both operands of a comparison or arithmetic the same type.
func unify(l, r Expr) (Expr, Expr, error) {
	lt, rt := l.Type(), r.Type()
	switch {
	case lt == rt && lt != access.TypeNull:
		return l, r, nil
	case lt == access.TypeNull && rt == access.TypeNull:
		n := &Const{access.Null(access.TypeInt)}
		return n, n, nil
	case lt == access.TypeNull:
		return &Const{access.Null(rt)}, r, nil
	case rt == access.TypeNull:
		return l, &Const{access.Null(lt)}, nil
	case numeric(lt) && numeric(rt):
		return toDouble(l), toDouble(r), nil
	case lt == access.TypeTimestamp && rt == access.TypeVarchar:
		c, err := timestampConst(r)
		return l, c, err
	case rt == access.TypeTimestamp && lt == access.TypeVarchar:
		c, err := timestampConst(l)
		return c, r, err
	}
	return nil, nil, errs.New(errs.DatatypeMismatch, "cannot combine %s and %s", lt, rt)
}

// timestampConst reads a string literal used where a TIMESTAMP is expected.
func timestampConst(e Expr) (Expr, error) {
	c, ok := e.(*Const)
	if !ok {
		return nil, errs.New(errs.DatatypeMismatch, "cannot use a VARCHAR column as a TIMESTAMP")
	}
	if c.V.Null {
		return &Const{access.Null(access.TypeTimestamp)}, nil
	}
	v, err := access.ParseTimestamp(c.V.S)
	return &Const{v}, err
}

func (sc *scope) binary(e *sql.Binary) (Expr, error) {
	l, err := sc.expr(e.L)
	if err != nil {
		return nil, err
	}
	r, err := sc.expr(e.R)
	if err != nil {
		return nil, err
	}
	if e.Op == "AND" || e.Op == "OR" {
		if l, err = asBool(l, e.Op); err != nil {
			return nil, err
		}
		if r, err = asBool(r, e.Op); err != nil {
			return nil, err
		}
		return fold(&Logic{e.Op == "OR", l, r}, l, r), nil
	}
	if l, r, err = unify(l, r); err != nil {
		return nil, err
	}
	switch e.Op {
	case "+", "-", "*", "/":
		if !numeric(l.Type()) {
			return nil, errs.New(errs.UndefinedFunction, "operator %s does not work on %s", e.Op, l.Type())
		}
		return fold(&Arith{e.Op[0], l, r}, l, r), nil
	}
	return fold(&Cmp{e.Op, l, r}, l, r), nil
}

func (sc *scope) call(e *sql.FuncCall) (Expr, error) {
	switch e.Name {
	case "count", "sum", "min", "max", "avg":
	default:
		return nil, errs.New(errs.UndefinedFunction, "function %s does not exist", e.Name)
	}
	if !sc.aggs {
		return nil, errs.New(errs.Grouping, "aggregate %s is not allowed here", e.Name)
	}
	if sc.inAgg {
		return nil, errs.New(errs.Grouping, "aggregate calls cannot be nested")
	}
	sc.sawAggs = true
	if e.Star {
		if e.Name != "count" {
			return nil, errs.New(errs.UndefinedFunction, "%s(*) does not exist", e.Name)
		}
		return &Agg{Func: "count"}, nil
	}
	if len(e.Args) != 1 {
		return nil, errs.New(errs.UndefinedFunction, "%s takes one argument", e.Name)
	}
	sc.inAgg = true
	x, err := sc.expr(e.Args[0])
	sc.inAgg = false
	if err != nil {
		return nil, err
	}
	if x.Type() == access.TypeNull {
		x = &Const{access.Null(access.TypeInt)}
	}
	switch e.Name {
	case "sum", "avg":
		if !numeric(x.Type()) {
			return nil, errs.New(errs.UndefinedFunction, "%s does not work on %s", e.Name, x.Type())
		}
	}
	return &Agg{Func: e.Name, Arg: x}, nil
}

func bindConds(sc *scope, e sql.Expr, where string) ([]Expr, error) {
	if e == nil {
		return nil, nil
	}
	x, err := sc.expr(e)
	if err != nil {
		return nil, err
	}
	if x, err = asBool(x, where); err != nil {
		return nil, err
	}
	var out []Expr
	for _, c := range Conjuncts(x) {
		if k, ok := c.(*Const); ok && k.V.IsTrue() {
			continue
		}
		out = append(out, c)
	}
	return out, nil
}

func bindSelect(s *sql.SelectStmt, resolve Resolver) (*Select, error) {
	out := &Select{Limit: s.Limit}
	sc := &scope{}
	if s.From != nil {
		refs := []sql.TableRef{s.From.First}
		for _, j := range s.From.Joins {
			refs = append(refs, j.Table)
		}
		seen := map[string]bool{}
		for i, r := range refs {
			info, err := resolve(r.Name)
			if err != nil {
				return nil, err
			}
			if seen[r.Alias] {
				return nil, errs.New("42712", "table name %q appears twice; give one an alias", r.Alias)
			}
			seen[r.Alias] = true
			sc.tables = append(sc.tables, Table{info, r.Alias})
			if i > 0 { // ON sees the tables joined so far
				c, err := bindConds(sc, s.From.Joins[i-1].On, "JOIN ... ON")
				if err != nil {
					return nil, err
				}
				out.Conds = append(out.Conds, c...)
			}
		}
		// Names were rendered while only some tables were in scope; qualify
		// them all the same way now.
		if len(sc.tables) > 1 {
			for i := range out.Conds {
				out.Conds[i] = Map(out.Conds[i], sc.qualify)
			}
		}
	}
	out.Tables = sc.tables
	w, err := bindConds(sc, s.Where, "WHERE")
	if err != nil {
		return nil, err
	}
	out.Conds = append(out.Conds, w...)

	sc.aggs = true
	for _, it := range s.Items {
		if it.Star {
			n := len(out.Items)
			if len(sc.tables) == 0 {
				return nil, errs.New(errs.Syntax, "SELECT * needs a FROM clause")
			}
			matched := false
			for ti, t := range sc.tables {
				if it.StarTable != "" && it.StarTable != t.Alias {
					continue
				}
				matched = true
				for ci, c := range t.Info.Cols {
					col := &Col{Tab: ti, Idx: ci, Typ: c.Type, Name: c.Name}
					out.Items = append(out.Items, sc.qualify(col))
					out.Names = append(out.Names, c.Name)
				}
			}
			if !matched || len(out.Items) == n {
				return nil, errs.New(errs.UndefinedTable, "table %q is not in the FROM clause", it.StarTable)
			}
			continue
		}
		e, err := sc.expr(it.Expr)
		if err != nil {
			return nil, err
		}
		if e.Type() == access.TypeNull {
			e = &Const{access.Null(access.TypeVarchar)}
		}
		out.Items = append(out.Items, e)
		out.Names = append(out.Names, itemName(it))
	}

	for _, g := range s.GroupBy {
		e, err := bindGroupKey(sc, g, s, out)
		if err != nil {
			return nil, err
		}
		out.GroupBy = append(out.GroupBy, e)
	}
	for _, o := range s.OrderBy {
		e, err := bindOrderKey(sc, o.Expr, s, out)
		if err != nil {
			return nil, err
		}
		out.OrderBy = append(out.OrderBy, OrderKey{e, o.Desc})
	}
	if !sc.sawAggs && len(out.GroupBy) == 0 {
		return out, nil
	}

	out.Grouped = true
	for i := range out.Items {
		if out.Items[i], err = out.lift(out.Items[i]); err != nil {
			return nil, err
		}
	}
	for i := range out.OrderBy {
		if out.OrderBy[i].Expr, err = out.lift(out.OrderBy[i].Expr); err != nil {
			return nil, err
		}
	}
	return out, nil
}

func (sc *scope) qualify(e Expr) Expr {
	c, ok := e.(*Col)
	if !ok || len(sc.tables) < 2 {
		return e
	}
	t := sc.tables[c.Tab]
	return &Col{Tab: c.Tab, Idx: c.Idx, Typ: c.Typ, Name: t.Alias + "." + t.Info.Cols[c.Idx].Name}
}

func itemName(it sql.SelectItem) string {
	if it.Alias != "" {
		return it.Alias
	}
	switch e := it.Expr.(type) {
	case *sql.ColumnRef:
		return e.Name
	case *sql.FuncCall:
		return e.Name
	}
	return "?column?"
}

// ordinal resolves GROUP BY 2 and ORDER BY 2.
func ordinal(e sql.Expr, clause string, out *Select) (Expr, bool, error) {
	l, ok := e.(*sql.Literal)
	if !ok {
		return nil, false, nil
	}
	if l.Value.Type != access.TypeInt || l.Value.I < 1 || l.Value.I > int64(len(out.Items)) {
		return nil, false, errs.New(errs.Syntax, "%s position is not in the select list", clause)
	}
	return out.Items[l.Value.I-1], true, nil
}

func aliased(e sql.Expr, s *sql.SelectStmt, out *Select) Expr {
	r, ok := e.(*sql.ColumnRef)
	if !ok || r.Table != "" {
		return nil
	}
	n := 0
	for _, it := range s.Items {
		if it.Star {
			return nil // positions no longer line up; plain column names still work
		}
		if it.Alias == r.Name {
			return out.Items[n]
		}
		n++
	}
	return nil
}

func bindGroupKey(sc *scope, g sql.Expr, s *sql.SelectStmt, out *Select) (Expr, error) {
	e, ok, err := ordinal(g, "GROUP BY", out)
	if err != nil {
		return nil, err
	}
	if !ok {
		saw := sc.sawAggs
		sc.aggs = false
		e, err = sc.expr(g)
		sc.aggs, sc.sawAggs = true, saw
		if errs.CodeOf(err) == errs.UndefinedColumn {
			if a := aliased(g, s, out); a != nil {
				e, err = a, nil
			}
		}
		if err != nil {
			return nil, err
		}
	}
	hasAgg := false
	Map(e, func(x Expr) Expr {
		if _, ok := x.(*Agg); ok {
			hasAgg = true
		}
		return x
	})
	if hasAgg {
		return nil, errs.New(errs.Grouping, "aggregates are not allowed in GROUP BY")
	}
	return e, nil
}

func bindOrderKey(sc *scope, o sql.Expr, s *sql.SelectStmt, out *Select) (Expr, error) {
	e, ok, err := ordinal(o, "ORDER BY", out)
	if err != nil || ok {
		return e, err
	}
	if a := aliased(o, s, out); a != nil {
		return a, nil
	}
	return sc.expr(o)
}

// key identifies an expression for GROUP BY matching.
func key(e Expr) string {
	return Map(e, func(x Expr) Expr {
		if c, ok := x.(*Col); ok {
			return &Col{Name: fmt.Sprintf("$%d.%d", c.Tab, c.Idx)}
		}
		return x
	}).String() + "/" + e.Type().String()
}

// lift rewrites an expression over the input rows into one over the aggregate
// output: group keys become columns 0..k-1 and aggregates follow them.
func (out *Select) lift(e Expr) (Expr, error) {
	k := key(e)
	for i, g := range out.GroupBy {
		if key(g) == k {
			return &Col{Tab: GroupTab, Idx: i, Typ: g.Type(), Name: e.String()}, nil
		}
	}
	var err error
	two := func(l, r Expr) (Expr, Expr) {
		var a, b Expr
		if a, err = out.lift(l); err == nil {
			b, err = out.lift(r)
		}
		return a, b
	}
	switch x := e.(type) {
	case *Agg:
		for i, a := range out.Aggs {
			if key(a) == k {
				return &Col{Tab: GroupTab, Idx: len(out.GroupBy) + i, Typ: a.Type(), Name: a.String()}, nil
			}
		}
		out.Aggs = append(out.Aggs, x)
		return &Col{Tab: GroupTab, Idx: len(out.GroupBy) + len(out.Aggs) - 1, Typ: x.Type(), Name: x.String()}, nil
	case *Col:
		return nil, errs.New(errs.Grouping, "column %q must appear in GROUP BY or inside an aggregate", x.Name)
	case *Cast:
		y, err := out.lift(x.X)
		return &Cast{y}, err
	case *Neg:
		y, err := out.lift(x.X)
		return &Neg{y}, err
	case *Not:
		y, err := out.lift(x.X)
		return &Not{y}, err
	case *IsNull:
		y, err := out.lift(x.X)
		return &IsNull{y, x.Neg}, err
	case *Arith:
		l, r := two(x.L, x.R)
		return &Arith{x.Op, l, r}, err
	case *Cmp:
		l, r := two(x.L, x.R)
		return &Cmp{x.Op, l, r}, err
	case *Logic:
		l, r := two(x.L, x.R)
		return &Logic{x.Or, l, r}, err
	}
	return e, nil
}

func writable(resolve Resolver, name string) (*catalog.TableInfo, error) {
	info, err := resolve(name)
	if err != nil {
		return nil, err
	}
	if info.System {
		return nil, errs.New(errs.InsufficientRights, "%q is a system table", name)
	}
	return info, nil
}

// assign converts e to the type of the column it is stored in.
func assign(c *access.Column, e Expr) (Expr, error) {
	from := e.Type()
	switch {
	case from == c.Type:
		return e, nil
	case from == access.TypeNull:
		return &Const{access.Null(c.Type)}, nil
	case from == access.TypeInt && c.Type == access.TypeDouble:
		return toDouble(e), nil
	case from == access.TypeVarchar && c.Type == access.TypeTimestamp:
		if _, ok := e.(*Const); ok {
			return timestampConst(e)
		}
	}
	return nil, errs.New(errs.DatatypeMismatch, "column %q is %s but the value is %s", c.Name, c.Type, from)
}

func bindInsert(s *sql.InsertStmt, resolve Resolver) (*Insert, error) {
	info, err := writable(resolve, s.Table)
	if err != nil {
		return nil, err
	}
	target := make([]int, 0, len(info.Cols))
	if len(s.Columns) == 0 {
		for i := range info.Cols {
			target = append(target, i)
		}
	}
	seen := map[int]bool{}
	for _, name := range s.Columns {
		i := info.Column(name)
		if i < 0 {
			return nil, errs.New(errs.UndefinedColumn, "column %q does not exist in %q", name, s.Table)
		}
		if seen[i] {
			return nil, errs.New(errs.DuplicateColumn, "column %q appears twice", name)
		}
		seen[i] = true
		target = append(target, i)
	}
	out := &Insert{Table: info}
	sc := &scope{}
	for _, r := range s.Rows {
		if len(r) != len(target) {
			return nil, errs.New(errs.Syntax, "INSERT has %d values for %d columns", len(r), len(target))
		}
		row := make([]Expr, len(info.Cols))
		for i := range row {
			row[i] = &Const{access.Null(info.Cols[i].Type)}
		}
		for i, e := range r {
			x, err := sc.expr(e)
			if err != nil {
				return nil, err
			}
			if row[target[i]], err = assign(&info.Cols[target[i]], x); err != nil {
				return nil, err
			}
		}
		out.Rows = append(out.Rows, row)
	}
	return out, nil
}

func bindUpdate(s *sql.UpdateStmt, resolve Resolver) (*Update, error) {
	info, err := writable(resolve, s.Table)
	if err != nil {
		return nil, err
	}
	sc := &scope{tables: []Table{{info, s.Table}}}
	out := &Update{Table: info}
	seen := map[int]bool{}
	for _, c := range s.Sets {
		i := info.Column(c.Column)
		if i < 0 {
			return nil, errs.New(errs.UndefinedColumn, "column %q does not exist in %q", c.Column, s.Table)
		}
		if seen[i] {
			return nil, errs.New(errs.DuplicateColumn, "column %q is set twice", c.Column)
		}
		seen[i] = true
		x, err := sc.expr(c.Expr)
		if err != nil {
			return nil, err
		}
		if x, err = assign(&info.Cols[i], x); err != nil {
			return nil, err
		}
		out.Sets = append(out.Sets, Set{i, x})
	}
	out.Conds, err = bindConds(sc, s.Where, "WHERE")
	return out, err
}

func bindDelete(s *sql.DeleteStmt, resolve Resolver) (*Delete, error) {
	info, err := writable(resolve, s.Table)
	if err != nil {
		return nil, err
	}
	conds, err := bindConds(&scope{tables: []Table{{info, s.Table}}}, s.Where, "WHERE")
	return &Delete{info, conds}, err
}
