package sql

import (
	"strconv"
	"strings"

	"thoth/internal/access"
	"thoth/internal/errs"
)

// Parsed is one statement with its source text.
type Parsed struct {
	Stmt Stmt
	Text string
}

// maxDepth bounds expression nesting so hostile input cannot exhaust the stack.
const maxDepth = 1000

type parser struct {
	src   string
	toks  []token
	i     int
	depth int
}

// Parse reads one or more statements separated by semicolons.
func Parse(src string) ([]Parsed, error) {
	p := &parser{src: src}
	for i := 0; ; {
		t, err := next(src, i)
		if err != nil {
			return nil, err
		}
		p.toks = append(p.toks, t)
		if t.kind == tokEOF {
			break
		}
		i = t.end
	}
	var out []Parsed
	for {
		for p.acceptOp(";") {
		}
		if p.peek().kind == tokEOF {
			return out, nil
		}
		start := p.peek().pos
		s, err := p.statement()
		if err != nil {
			return nil, err
		}
		if t := p.peek(); t.kind != tokEOF && !p.isOp(";") {
			return nil, p.unexpected("end of statement")
		}
		out = append(out, Parsed{s, strings.TrimSpace(src[start:p.peek().pos])})
	}
}

func (p *parser) peek() token { return p.toks[p.i] }
func (p *parser) advance() token {
	t := p.toks[p.i]
	if t.kind != tokEOF {
		p.i++
	}
	return t
}

func (p *parser) isOp(s string) bool { t := p.peek(); return t.kind == tokOp && t.text == s }
func (p *parser) isKw(s string) bool { t := p.peek(); return t.kind == tokKeyword && t.text == s }

// isWord matches a non-reserved word such as KEY or VACUUM.
func (p *parser) isWord(s string) bool {
	t := p.peek()
	return t.kind == tokIdent && t.text == s && p.src[t.pos] != '"'
}

func (p *parser) accept(ok bool) bool {
	if ok {
		p.i++
	}
	return ok
}
func (p *parser) acceptOp(s string) bool   { return p.accept(p.isOp(s)) }
func (p *parser) acceptKw(s string) bool   { return p.accept(p.isKw(s)) }
func (p *parser) acceptWord(s string) bool { return p.accept(p.isWord(s)) }

func (p *parser) unexpected(want string) error {
	t := p.peek()
	got := "end of input"
	if t.kind != tokEOF {
		got = strconv.Quote(p.src[t.pos:t.end])
	}
	return syntaxError(p.src, t.pos, "expected %s but found %s", want, got)
}

func (p *parser) expectOp(s string) error {
	if p.acceptOp(s) {
		return nil
	}
	return p.unexpected(strconv.Quote(s))
}

func (p *parser) expectKw(s string) error {
	if p.acceptKw(s) {
		return nil
	}
	return p.unexpected(s)
}

func (p *parser) ident(what string) (string, error) {
	if t := p.peek(); t.kind == tokIdent {
		p.i++
		return t.text, nil
	}
	return "", p.unexpected(what)
}

func (p *parser) statement() (Stmt, error) {
	t := p.peek()
	if t.kind == tokKeyword {
		p.i++
		switch t.text {
		case "SELECT":
			return p.selectStmt()
		case "INSERT":
			return p.insertStmt()
		case "UPDATE":
			return p.updateStmt()
		case "DELETE":
			return p.deleteStmt()
		case "CREATE":
			return p.createStmt()
		case "DROP":
			return p.dropStmt()
		case "BEGIN", "COMMIT", "ROLLBACK":
			if !p.acceptWord("transaction") {
				p.acceptWord("work")
			}
			switch t.text {
			case "BEGIN":
				return &BeginStmt{}, nil
			case "COMMIT":
				return &CommitStmt{}, nil
			}
			return &RollbackStmt{}, nil
		case "EXPLAIN":
			at := p.peek()
			s, err := p.statement()
			if err != nil {
				return nil, err
			}
			switch s.(type) {
			case *SelectStmt, *InsertStmt, *UpdateStmt, *DeleteStmt:
				return &ExplainStmt{s}, nil
			}
			return nil, syntaxError(p.src, at.pos, "EXPLAIN needs a SELECT, INSERT, UPDATE or DELETE")
		}
		p.i--
	}
	if p.acceptWord("vacuum") {
		s := &VacuumStmt{}
		if p.peek().kind == tokIdent {
			s.Table, _ = p.ident("table name")
		}
		return s, nil
	}
	return nil, p.unexpected("a statement")
}

func (p *parser) tableRef() (TableRef, error) {
	var r TableRef
	var err error
	if r.Name, err = p.ident("table name"); err != nil {
		return r, err
	}
	r.Alias = r.Name
	if p.acceptKw("AS") {
		r.Alias, err = p.ident("alias")
	} else if p.peek().kind == tokIdent {
		r.Alias, err = p.ident("alias")
	}
	return r, err
}

func (p *parser) selectStmt() (Stmt, error) {
	s := &SelectStmt{}
	for {
		it, err := p.selectItem()
		if err != nil {
			return nil, err
		}
		s.Items = append(s.Items, it)
		if !p.acceptOp(",") {
			break
		}
	}
	var err error
	if p.acceptKw("FROM") {
		s.From = &FromClause{}
		if s.From.First, err = p.tableRef(); err != nil {
			return nil, err
		}
		for p.isKw("JOIN") || p.isKw("INNER") {
			if p.acceptKw("INNER") && !p.isKw("JOIN") {
				return nil, p.unexpected("JOIN")
			}
			p.i++
			var j Join
			if j.Table, err = p.tableRef(); err != nil {
				return nil, err
			}
			if err = p.expectKw("ON"); err != nil {
				return nil, err
			}
			if j.On, err = p.expr(); err != nil {
				return nil, err
			}
			s.From.Joins = append(s.From.Joins, j)
		}
	}
	if s.Where, err = p.where(); err != nil {
		return nil, err
	}
	if p.acceptKw("GROUP") {
		if err := p.expectKw("BY"); err != nil {
			return nil, err
		}
		for {
			e, err := p.expr()
			if err != nil {
				return nil, err
			}
			s.GroupBy = append(s.GroupBy, e)
			if !p.acceptOp(",") {
				break
			}
		}
	}
	if p.acceptKw("ORDER") {
		if err := p.expectKw("BY"); err != nil {
			return nil, err
		}
		for {
			e, err := p.expr()
			if err != nil {
				return nil, err
			}
			it := OrderItem{Expr: e}
			if p.acceptKw("DESC") {
				it.Desc = true
			} else {
				p.acceptKw("ASC")
			}
			s.OrderBy = append(s.OrderBy, it)
			if !p.acceptOp(",") {
				break
			}
		}
	}
	if p.acceptKw("LIMIT") {
		t := p.peek()
		if t.kind != tokInt {
			return nil, p.unexpected("a row count")
		}
		p.i++
		n, err := strconv.ParseInt(t.text, 10, 64)
		if err != nil {
			return nil, syntaxError(p.src, t.pos, "LIMIT is out of range")
		}
		s.Limit = &n
	}
	return s, nil
}

func (p *parser) selectItem() (SelectItem, error) {
	if p.acceptOp("*") {
		return SelectItem{Star: true}, nil
	}
	if p.peek().kind == tokIdent && p.i+2 < len(p.toks) {
		dot, star := p.toks[p.i+1], p.toks[p.i+2]
		if dot.kind == tokOp && dot.text == "." && star.kind == tokOp && star.text == "*" {
			name := p.advance().text
			p.i += 2
			return SelectItem{Star: true, StarTable: name}, nil
		}
	}
	e, err := p.expr()
	if err != nil {
		return SelectItem{}, err
	}
	it := SelectItem{Expr: e}
	if p.acceptKw("AS") {
		it.Alias, err = p.ident("alias")
	} else if p.peek().kind == tokIdent {
		it.Alias, err = p.ident("alias")
	}
	return it, err
}

func (p *parser) where() (Expr, error) {
	if !p.acceptKw("WHERE") {
		return nil, nil
	}
	return p.expr()
}

func (p *parser) insertStmt() (Stmt, error) {
	if err := p.expectKw("INTO"); err != nil {
		return nil, err
	}
	s := &InsertStmt{}
	var err error
	if s.Table, err = p.ident("table name"); err != nil {
		return nil, err
	}
	if p.acceptOp("(") {
		for {
			c, err := p.ident("column name")
			if err != nil {
				return nil, err
			}
			s.Columns = append(s.Columns, c)
			if !p.acceptOp(",") {
				break
			}
		}
		if err := p.expectOp(")"); err != nil {
			return nil, err
		}
	}
	if err := p.expectKw("VALUES"); err != nil {
		return nil, err
	}
	for {
		if err := p.expectOp("("); err != nil {
			return nil, err
		}
		var row []Expr
		for {
			e, err := p.expr()
			if err != nil {
				return nil, err
			}
			row = append(row, e)
			if !p.acceptOp(",") {
				break
			}
		}
		if err := p.expectOp(")"); err != nil {
			return nil, err
		}
		s.Rows = append(s.Rows, row)
		if !p.acceptOp(",") {
			return s, nil
		}
	}
}

func (p *parser) updateStmt() (Stmt, error) {
	s := &UpdateStmt{}
	var err error
	if s.Table, err = p.ident("table name"); err != nil {
		return nil, err
	}
	if err := p.expectKw("SET"); err != nil {
		return nil, err
	}
	for {
		var c SetClause
		if c.Column, err = p.ident("column name"); err != nil {
			return nil, err
		}
		if err := p.expectOp("="); err != nil {
			return nil, err
		}
		if c.Expr, err = p.expr(); err != nil {
			return nil, err
		}
		s.Sets = append(s.Sets, c)
		if !p.acceptOp(",") {
			break
		}
	}
	s.Where, err = p.where()
	return s, err
}

func (p *parser) deleteStmt() (Stmt, error) {
	if err := p.expectKw("FROM"); err != nil {
		return nil, err
	}
	s := &DeleteStmt{}
	var err error
	if s.Table, err = p.ident("table name"); err != nil {
		return nil, err
	}
	s.Where, err = p.where()
	return s, err
}

func (p *parser) createStmt() (Stmt, error) {
	unique := p.acceptKw("UNIQUE")
	if unique || p.isKw("INDEX") {
		if err := p.expectKw("INDEX"); err != nil {
			return nil, err
		}
		s := &CreateIndexStmt{Unique: unique}
		var err error
		if s.Name, err = p.ident("index name"); err != nil {
			return nil, err
		}
		if err := p.expectKw("ON"); err != nil {
			return nil, err
		}
		if s.Table, err = p.ident("table name"); err != nil {
			return nil, err
		}
		if err := p.expectOp("("); err != nil {
			return nil, err
		}
		if s.Column, err = p.ident("column name"); err != nil {
			return nil, err
		}
		if p.isOp(",") {
			return nil, errs.New(errs.NotSupported, "an index covers a single column")
		}
		return s, p.expectOp(")")
	}
	if !p.acceptKw("TABLE") {
		return nil, p.unexpected("TABLE or INDEX")
	}
	s := &CreateTableStmt{}
	var err error
	if s.Name, err = p.ident("table name"); err != nil {
		return nil, err
	}
	if err := p.expectOp("("); err != nil {
		return nil, err
	}
	pk := func(i int) error {
		for _, c := range s.Columns {
			if c.PrimaryKey {
				return errs.New(errs.Syntax, "table %q has more than one PRIMARY KEY", s.Name)
			}
		}
		s.Columns[i].PrimaryKey, s.Columns[i].Nullable = true, false
		return nil
	}
	for {
		if p.acceptKw("PRIMARY") { // PRIMARY KEY (column)
			if !p.acceptWord("key") {
				return nil, p.unexpected("KEY")
			}
			if err := p.expectOp("("); err != nil {
				return nil, err
			}
			name, err := p.ident("column name")
			if err != nil {
				return nil, err
			}
			if p.isOp(",") {
				return nil, errs.New(errs.NotSupported, "a PRIMARY KEY covers a single column")
			}
			if err := p.expectOp(")"); err != nil {
				return nil, err
			}
			at := -1
			for i, c := range s.Columns {
				if c.Name == name {
					at = i
				}
			}
			if at < 0 {
				return nil, errs.New(errs.UndefinedColumn, "PRIMARY KEY column %q does not exist", name)
			}
			if err := pk(at); err != nil {
				return nil, err
			}
		} else {
			c := access.Column{Nullable: true}
			if c.Name, err = p.ident("column name"); err != nil {
				return nil, err
			}
			if err := p.columnType(&c); err != nil {
				return nil, err
			}
			s.Columns = append(s.Columns, c)
			at := len(s.Columns) - 1
			for {
				if p.acceptKw("NOT") {
					if err := p.expectKw("NULL"); err != nil {
						return nil, err
					}
					s.Columns[at].Nullable = false
				} else if p.acceptKw("PRIMARY") {
					if !p.acceptWord("key") {
						return nil, p.unexpected("KEY")
					}
					if err := pk(at); err != nil {
						return nil, err
					}
				} else {
					break
				}
			}
		}
		if !p.acceptOp(",") {
			break
		}
	}
	if len(s.Columns) == 0 {
		return nil, errs.New(errs.Syntax, "table %q has no columns", s.Name)
	}
	return s, p.expectOp(")")
}

func (p *parser) columnType(c *access.Column) error {
	t := p.peek()
	name, err := p.ident("a column type")
	if err != nil {
		return err
	}
	switch name {
	case "int", "integer", "bigint":
		c.Type = access.TypeInt
	case "double":
		p.acceptWord("precision")
		c.Type = access.TypeDouble
	case "boolean", "bool":
		c.Type = access.TypeBool
	case "timestamp":
		c.Type = access.TypeTimestamp
	case "varchar":
		c.Type = access.TypeVarchar
		if err := p.expectOp("("); err != nil {
			return err
		}
		n := p.peek()
		if n.kind != tokInt {
			return p.unexpected("a length")
		}
		p.i++
		c.Len, err = strconv.Atoi(n.text)
		if err != nil || c.Len < 1 || c.Len > access.MaxVarchar {
			return syntaxError(p.src, n.pos, "VARCHAR length must be between 1 and %d", access.MaxVarchar)
		}
		return p.expectOp(")")
	default:
		return syntaxError(p.src, t.pos, "unknown column type %q", name)
	}
	return nil
}

func (p *parser) dropStmt() (Stmt, error) {
	if p.acceptKw("TABLE") {
		n, err := p.ident("table name")
		return &DropTableStmt{n}, err
	}
	if p.acceptKw("INDEX") {
		n, err := p.ident("index name")
		return &DropIndexStmt{n}, err
	}
	return nil, p.unexpected("TABLE or INDEX")
}

// Expressions, one function per precedence level:
// OR < AND < NOT < comparison < + - < * / < unary minus.

func (p *parser) enter() error {
	if p.depth++; p.depth > maxDepth {
		return errs.New(errs.ProgramLimit, "expression is nested too deeply")
	}
	return nil
}

func (p *parser) expr() (Expr, error) {
	if err := p.enter(); err != nil {
		return nil, err
	}
	defer func() { p.depth-- }()
	return p.chain([]string{"OR"}, true, func() (Expr, error) {
		return p.chain([]string{"AND"}, true, p.notExpr)
	})
}

// chain parses left-associative binary operators of one level.
func (p *parser) chain(ops []string, kw bool, sub func() (Expr, error)) (Expr, error) {
	l, err := sub()
	if err != nil {
		return nil, err
	}
	for n := 0; ; n++ {
		op := ""
		for _, o := range ops {
			if kw && p.acceptKw(o) || !kw && p.acceptOp(o) {
				op = o
				break
			}
		}
		if op == "" {
			return l, nil
		}
		if n >= maxDepth*10 {
			return nil, errs.New(errs.ProgramLimit, "expression is too long")
		}
		r, err := sub()
		if err != nil {
			return nil, err
		}
		l = &Binary{op, l, r}
	}
}

func (p *parser) notExpr() (Expr, error) {
	if p.acceptKw("NOT") {
		if err := p.enter(); err != nil {
			return nil, err
		}
		defer func() { p.depth-- }()
		x, err := p.notExpr()
		return &Unary{"NOT", x}, err
	}
	l, err := p.additive()
	if err != nil {
		return nil, err
	}
	for {
		if p.acceptKw("IS") {
			not := p.acceptKw("NOT")
			if err := p.expectKw("NULL"); err != nil {
				return nil, err
			}
			l = &IsNull{l, not}
			continue
		}
		t := p.peek()
		if t.kind != tokOp {
			return l, nil
		}
		switch t.text {
		case "=", "<>", "<", "<=", ">", ">=":
			if b, ok := l.(*Binary); ok && isComparison(b.Op) && p.src[p.toks[p.i-1].pos] != ')' {
				return nil, syntaxError(p.src, t.pos, "comparisons cannot be chained")
			}
			p.i++
			r, err := p.additive()
			if err != nil {
				return nil, err
			}
			l = &Binary{t.text, l, r}
		default:
			return l, nil
		}
	}
}

func isComparison(op string) bool {
	switch op {
	case "=", "<>", "<", "<=", ">", ">=":
		return true
	}
	return false
}

func (p *parser) additive() (Expr, error) {
	return p.chain([]string{"+", "-"}, false, func() (Expr, error) {
		return p.chain([]string{"*", "/"}, false, p.unary)
	})
}

func (p *parser) unary() (Expr, error) {
	if p.acceptOp("-") {
		if t := p.peek(); t.kind == tokInt { // so that the smallest INT can be written
			p.i++
			return p.intLiteral("-"+t.text, t.pos)
		}
		if err := p.enter(); err != nil {
			return nil, err
		}
		defer func() { p.depth-- }()
		x, err := p.unary()
		return &Unary{"-", x}, err
	}
	if p.acceptOp("+") {
		if err := p.enter(); err != nil {
			return nil, err
		}
		defer func() { p.depth-- }()
		return p.unary()
	}
	return p.primary()
}

func (p *parser) intLiteral(text string, pos int) (Expr, error) {
	n, err := strconv.ParseInt(text, 10, 64)
	if err != nil {
		return nil, errs.New(errs.NumericOutOfRange, "integer %s is out of range for INT", text)
	}
	return &Literal{access.Int(n)}, nil
}

func (p *parser) primary() (Expr, error) {
	t := p.peek()
	switch t.kind {
	case tokInt:
		p.i++
		return p.intLiteral(t.text, t.pos)
	case tokFloat:
		p.i++
		f, err := strconv.ParseFloat(t.text, 64)
		if err != nil {
			return nil, errs.New(errs.NumericOutOfRange, "number %s is out of range for DOUBLE", t.text)
		}
		return &Literal{access.Double(f)}, nil
	case tokString:
		p.i++
		return &Literal{access.Varchar(t.text)}, nil
	case tokKeyword:
		switch t.text {
		case "NULL":
			p.i++
			return &Literal{access.Null(access.TypeNull)}, nil
		case "TRUE", "FALSE":
			p.i++
			return &Literal{access.Bool(t.text == "TRUE")}, nil
		}
	case tokOp:
		if t.text == "(" {
			p.i++
			e, err := p.expr()
			if err != nil {
				return nil, err
			}
			return e, p.expectOp(")")
		}
	case tokIdent:
		p.i++
		if t.text == "timestamp" && p.peek().kind == tokString {
			v, err := access.ParseTimestamp(p.advance().text)
			return &Literal{v}, err
		}
		if p.acceptOp("(") {
			f := &FuncCall{Name: t.text}
			if p.acceptOp("*") {
				f.Star = true
				return f, p.expectOp(")")
			}
			if p.acceptOp(")") {
				return f, nil
			}
			for {
				a, err := p.expr()
				if err != nil {
					return nil, err
				}
				f.Args = append(f.Args, a)
				if !p.acceptOp(",") {
					return f, p.expectOp(")")
				}
			}
		}
		if p.acceptOp(".") {
			c, err := p.ident("column name")
			return &ColumnRef{Table: t.text, Name: c}, err
		}
		return &ColumnRef{Name: t.text}, nil
	}
	return nil, p.unexpected("an expression")
}
