// Package planner turns bound statements into physical plans with a few fixed
// rules, and renders plans for EXPLAIN.
package planner

import (
	"fmt"
	"strings"

	"thoth/internal/binder"
	"thoth/internal/catalog"
)

// Node is one physical operator.
type Node interface {
	Children() []Node
	Label() string // one EXPLAIN line
}

type (
	// SeqScan reads a whole table.
	SeqScan struct{ Table *catalog.TableInfo }
	// ViewScan reads a system view.
	ViewScan struct{ Table *catalog.TableInfo }
	// Values produces rows of constants; SELECT without FROM uses one empty row.
	Values struct{ Rows [][]binder.Expr }
	// Filter keeps the rows for which every condition is true.
	Filter struct {
		Child Node
		Conds []binder.Expr
	}
	// Project computes the output columns.
	Project struct {
		Child Node
		Items []binder.Expr
		Names []string
	}
	// Sort orders rows in memory.
	Sort struct {
		Child Node
		Keys  []binder.OrderKey
	}
	// Limit stops after N rows.
	Limit struct {
		Child Node
		N     int64
	}
	// Insert stores the child's rows.
	Insert struct {
		Child Node
		Table *catalog.TableInfo
	}
	// Update replaces the child's rows.
	Update struct {
		Child Node
		Table *catalog.TableInfo
		Sets  []binder.Set
	}
	// Delete removes the child's rows.
	Delete struct {
		Child Node
		Table *catalog.TableInfo
	}
)

func (*SeqScan) Children() []Node   { return nil }
func (*ViewScan) Children() []Node  { return nil }
func (*Values) Children() []Node    { return nil }
func (n *Filter) Children() []Node  { return []Node{n.Child} }
func (n *Project) Children() []Node { return []Node{n.Child} }
func (n *Sort) Children() []Node    { return []Node{n.Child} }
func (n *Limit) Children() []Node   { return []Node{n.Child} }
func (n *Insert) Children() []Node  { return []Node{n.Child} }
func (n *Update) Children() []Node  { return []Node{n.Child} }
func (n *Delete) Children() []Node  { return []Node{n.Child} }

func (n *SeqScan) Label() string  { return "SeqScan on " + n.Table.Name }
func (n *ViewScan) Label() string { return "ViewScan on " + n.Table.Name }
func (n *Values) Label() string {
	if len(n.Rows) == 1 {
		return "Values (1 row)"
	}
	return fmt.Sprintf("Values (%d rows)", len(n.Rows))
}
func (n *Filter) Label() string  { return "Filter (" + binder.JoinConjuncts(n.Conds) + ")" }
func (n *Project) Label() string { return "Project (" + exprList(n.Items) + ")" }
func (n *Sort) Label() string {
	var s []string
	for _, k := range n.Keys {
		t := k.Expr.String()
		if k.Desc {
			t += " DESC"
		}
		s = append(s, t)
	}
	return "Sort (" + strings.Join(s, ", ") + ")"
}
func (n *Limit) Label() string  { return fmt.Sprintf("Limit (%d)", n.N) }
func (n *Insert) Label() string { return "Insert into " + n.Table.Name }
func (n *Update) Label() string {
	var s []string
	for _, x := range n.Sets {
		s = append(s, n.Table.Cols[x.Col].Name+" = "+x.Expr.String())
	}
	return "Update " + n.Table.Name + " (" + strings.Join(s, ", ") + ")"
}
func (n *Delete) Label() string { return "Delete from " + n.Table.Name }

func exprList(es []binder.Expr) string {
	var s []string
	for _, e := range es {
		s = append(s, e.String())
	}
	return strings.Join(s, ", ")
}

// Explain renders a plan as one line per operator, indented by depth.
func Explain(n Node) []string {
	var out []string
	var walk func(Node, int)
	walk = func(n Node, depth int) {
		out = append(out, strings.Repeat("  ", depth)+n.Label())
		for _, c := range n.Children() {
			walk(c, depth+1)
		}
	}
	walk(n, 0)
	return out
}
