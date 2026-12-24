package sql

import (
	"fmt"

	"thoth/internal/access"
)

func lineCol(line, col int) string { return fmt.Sprintf("line %d, column %d", line, col) }

// Stmt is a parsed statement.
type Stmt interface{ stmt() }

// Expr is a parsed expression.
type Expr interface{ expr() }

// Statements.
type (
	// SelectStmt is SELECT ... FROM ... WHERE ... GROUP BY ... ORDER BY ... LIMIT.
	SelectStmt struct {
		Items   []SelectItem
		From    *FromClause // nil for SELECT without FROM
		Where   Expr
		GroupBy []Expr
		OrderBy []OrderItem
		Limit   *int64
	}
	// SelectItem is an expression with an optional alias, or a star.
	SelectItem struct {
		Expr      Expr
		Alias     string
		Star      bool
		StarTable string // t in t.*
	}
	// FromClause is the first table and the inner joins that follow it.
	FromClause struct {
		First TableRef
		Joins []Join
	}
	// TableRef names a table; Alias defaults to the name.
	TableRef struct{ Name, Alias string }
	// Join is JOIN table ON condition.
	Join struct {
		Table TableRef
		On    Expr
	}
	// OrderItem is one ORDER BY key.
	OrderItem struct {
		Expr Expr
		Desc bool
	}
	// InsertStmt is INSERT INTO ... VALUES.
	InsertStmt struct {
		Table   string
		Columns []string // empty = all, in table order
		Rows    [][]Expr
	}
	// UpdateStmt is UPDATE ... SET ... WHERE.
	UpdateStmt struct {
		Table string
		Sets  []SetClause
		Where Expr
	}
	// SetClause is column = expression.
	SetClause struct {
		Column string
		Expr   Expr
	}
	// DeleteStmt is DELETE FROM ... WHERE.
	DeleteStmt struct {
		Table string
		Where Expr
	}
	// CreateTableStmt is CREATE TABLE.
	CreateTableStmt struct {
		Name    string
		Columns []access.Column
	}
	// DropTableStmt is DROP TABLE.
	DropTableStmt struct{ Name string }
	// CreateIndexStmt is CREATE [UNIQUE] INDEX name ON table (column).
	CreateIndexStmt struct {
		Name, Table, Column string
		Unique              bool
	}
	// DropIndexStmt is DROP INDEX.
	DropIndexStmt struct{ Name string }
	// BeginStmt, CommitStmt and RollbackStmt control transactions.
	BeginStmt    struct{}
	CommitStmt   struct{}
	RollbackStmt struct{}
	// ExplainStmt shows the plan of the statement inside it.
	ExplainStmt struct{ Stmt Stmt }
	// VacuumStmt is VACUUM [table]; an empty name means every table.
	VacuumStmt struct{ Table string }
)

func (*SelectStmt) stmt()      {}
func (*InsertStmt) stmt()      {}
func (*UpdateStmt) stmt()      {}
func (*DeleteStmt) stmt()      {}
func (*CreateTableStmt) stmt() {}
func (*DropTableStmt) stmt()   {}
func (*CreateIndexStmt) stmt() {}
func (*DropIndexStmt) stmt()   {}
func (*BeginStmt) stmt()       {}
func (*CommitStmt) stmt()      {}
func (*RollbackStmt) stmt()    {}
func (*ExplainStmt) stmt()     {}
func (*VacuumStmt) stmt()      {}

// Expressions.
type (
	// Literal is a constant.
	Literal struct{ Value access.Value }
	// ColumnRef is c or t.c.
	ColumnRef struct{ Table, Name string }
	// Unary is NOT x or -x.
	Unary struct {
		Op string
		X  Expr
	}
	// Binary is AND, OR, a comparison or arithmetic.
	Binary struct {
		Op   string
		L, R Expr
	}
	// IsNull is x IS [NOT] NULL.
	IsNull struct {
		X   Expr
		Not bool
	}
	// FuncCall is an aggregate call; Star marks COUNT(*).
	FuncCall struct {
		Name string
		Star bool
		Args []Expr
	}
)

func (*Literal) expr()   {}
func (*ColumnRef) expr() {}
func (*Unary) expr()     {}
func (*Binary) expr()    {}
func (*IsNull) expr()    {}
func (*FuncCall) expr()  {}
