// Package exec runs physical plans with the Volcano model: every operator
// pulls rows from the one below it.
package exec

import (
	"thoth/internal/access"
	"thoth/internal/errs"
	"thoth/internal/planner"
	"thoth/internal/storage"
	"thoth/internal/txn"
)

// Tuple is one row in flight. RID is set by table scans, so that UPDATE and
// DELETE know which version they saw.
type Tuple struct {
	Vals []access.Value
	RID  storage.RecordID
}

// Schema names and types the columns an operator produces.
type Schema []SchemaCol

// SchemaCol is one output column.
type SchemaCol struct {
	Name string
	Type access.Type
}

// Operator is one node of a running plan.
type Operator interface {
	Open() error
	Next() (Tuple, bool, error) // false = no more rows
	Close() error
	Schema() Schema
}

// Context is what operators need from the session.
type Context struct {
	Txn     *txn.Txn
	SortMem int // bytes a Sort may hold
}

// Build turns a plan into operators.
func Build(ctx *Context, n planner.Node) (Operator, error) {
	if len(n.Children()) == 0 {
		switch n := n.(type) {
		case *planner.SeqScan:
			return &seqScan{ctx: ctx, table: n.Table}, nil
		case *planner.IndexScan:
			return &indexScan{ctx: ctx, plan: n}, nil
		case *planner.ViewScan:
			return &viewScan{table: n.Table}, nil
		case *planner.Values:
			return &values{rows: n.Rows}, nil
		}
		return nil, errs.New(errs.Internal, "no operator for %T", n)
	}
	child, err := Build(ctx, n.Children()[0])
	if err != nil {
		return nil, err
	}
	switch n := n.(type) {
	case *planner.NestedLoopJoin:
		inner, err := Build(ctx, n.Inner)
		if err != nil {
			return nil, err
		}
		return &nestedLoopJoin{ctx: ctx, outer: child, inner: inner, conds: n.Conds}, nil
	case *planner.IndexNestedLoopJoin:
		return &indexJoin{outer: child, inner: &indexScan{ctx: ctx, plan: n.Inner}, conds: n.Conds}, nil
	case *planner.HashAggregate:
		return &hashAggregate{child: child, keys: n.Keys, aggs: n.Aggs}, nil
	case *planner.Filter:
		return &filter{child: child, conds: n.Conds}, nil
	case *planner.Project:
		return &project{child: child, items: n.Items, names: n.Names}, nil
	case *planner.Sort:
		return &sortOp{ctx: ctx, child: child, keys: n.Keys}, nil
	case *planner.Limit:
		return &limit{child: child, n: n.N}, nil
	case *planner.Insert:
		return &insert{dml: dml{ctx: ctx, child: child, table: n.Table}}, nil
	case *planner.Update:
		return &update{dml: dml{ctx: ctx, child: child, table: n.Table}, sets: n.Sets}, nil
	case *planner.Delete:
		return &deleteOp{dml: dml{ctx: ctx, child: child, table: n.Table}}, nil
	}
	return nil, errs.New(errs.Internal, "no operator for %T", n)
}

func tableSchema(cols []access.Column) Schema {
	s := make(Schema, len(cols))
	for i, c := range cols {
		s[i] = SchemaCol{c.Name, c.Type}
	}
	return s
}

// rowSize estimates the memory a buffered row takes.
func rowSize(vals []access.Value) int {
	n := 48 + 40*len(vals)
	for i := range vals {
		n += len(vals[i].S)
	}
	return n
}

// rowAlloc hands out rows from larger blocks, to spare the garbage collector.
type rowAlloc struct {
	block []access.Value
	last  int
}

func (a *rowAlloc) get(n int) []access.Value {
	r := a.peek(n)
	a.keep()
	return r
}

// peek returns a row that the next peek hands out again unless keep is
// called.
func (a *rowAlloc) peek(n int) []access.Value {
	if len(a.block) < n {
		a.block = make([]access.Value, 32*n)
	}
	a.last = n
	return a.block[:n:n]
}

func (a *rowAlloc) keep() {
	a.block = a.block[a.last:]
	a.last = 0
}
