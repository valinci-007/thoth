// Package server ties the layers together: the engine that executes SQL for a
// session, and the network listener in front of it.
package server

import (
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"

	"thoth/internal/access"
	"thoth/internal/binder"
	"thoth/internal/buffer"
	"thoth/internal/catalog"
	"thoth/internal/config"
	"thoth/internal/errs"
	"thoth/internal/exec"
	"thoth/internal/planner"
	"thoth/internal/sql"
	"thoth/internal/storage"
	"thoth/internal/txn"
	"thoth/internal/wire"
)

// Result is the outcome of one statement: rows for SELECT and EXPLAIN, and a
// command tag for everything.
type Result struct {
	Columns exec.Schema
	Rows    [][]access.Value
	Tag     string
}

// Sink receives a statement's output as it is produced.
type Sink interface {
	Columns(exec.Schema) error
	Row([]access.Value) error
	Complete(tag string) error
}

// Executor is the seam between the server and the query engine. Every SQL
// test can run through it in-process, without sockets.
type Executor interface {
	Execute(s *Session, sql string) ([]Result, error)
}

// Engine runs SQL against one data directory.
type Engine struct {
	cfg  config.Config
	disk *storage.DiskManager
	pool *buffer.Pool
	mgr  *txn.Manager
	cat  *catalog.Catalog
	log  *slog.Logger

	sessions atomic.Uint64
	single   sync.Mutex // one statement at a time until milestone 6
}

// Option adjusts how an engine is opened.
type Option func(*Engine)

// WithLogger sends the engine's log somewhere; the default discards it.
func WithLogger(l *slog.Logger) Option { return func(e *Engine) { e.log = l } }

// InitDatabase creates a data directory with the system tables.
func InitDatabase(dir string) error {
	if err := storage.InitDataDir(dir); err != nil {
		return err
	}
	disk, err := storage.OpenDiskManager(dir)
	if err != nil {
		return err
	}
	defer disk.Close()
	pool := buffer.New(disk, 64)
	if err := catalog.Bootstrap(pool); err != nil {
		return err
	}
	if err := pool.FlushAll(); err != nil {
		return err
	}
	return disk.SyncAll()
}

// OpenEngine opens a data directory.
func OpenEngine(dir string, cfg config.Config, opts ...Option) (*Engine, error) {
	ctl, err := storage.ReadControl(dir)
	if err != nil {
		return nil, err
	}
	disk, err := storage.OpenDiskManager(dir)
	if err != nil {
		return nil, err
	}
	e := &Engine{cfg: cfg, disk: disk, log: slog.New(slog.DiscardHandler)}
	for _, o := range opts {
		o(e)
	}
	e.pool = buffer.New(disk, cfg.BufferPoolMB<<20/storage.PageSize)
	e.mgr = txn.NewManager(ctl.NextTxid)
	t := e.mgr.Begin()
	if e.cat, err = catalog.Open(e.pool, t); err != nil {
		disk.Close()
		return nil, err
	}
	return e, e.mgr.Commit(t)
}

// Close writes everything out.
func (e *Engine) Close() error {
	if err := e.pool.FlushAll(); err != nil {
		return err
	}
	if err := e.disk.SyncAll(); err != nil {
		return err
	}
	return e.disk.Close()
}

// Session is one client's state.
type Session struct {
	ID     uint64
	Remote string
}

// NewSession starts a session.
func (e *Engine) NewSession() *Session { return &Session{ID: e.sessions.Add(1)} }

// EndSession releases a session's resources.
func (e *Engine) EndSession(s *Session) {}

// Cancel makes a session's running statement fail soon.
func (e *Engine) Cancel(s *Session) {}

// InTxn reports whether the session is inside BEGIN ... COMMIT.
func (s *Session) InTxn() bool { return false }

// State is the transaction state byte that Ready carries.
func (s *Session) State() byte { return wire.StateIdle }

// Execute runs every statement in the text and returns their results. It
// stops at the first error, returning the results so far with it.
func (e *Engine) Execute(s *Session, text string) ([]Result, error) {
	c := &collector{}
	err := e.ExecuteTo(s, text, c)
	return c.done, err
}

type collector struct {
	done []Result
	cur  Result
}

func (c *collector) Columns(s exec.Schema) error { c.cur.Columns = s; return nil }
func (c *collector) Row(r []access.Value) error  { c.cur.Rows = append(c.cur.Rows, r); return nil }
func (c *collector) Complete(tag string) error {
	c.cur.Tag = tag
	c.done = append(c.done, c.cur)
	c.cur = Result{}
	return nil
}

// ExecuteTo is Execute with streamed output.
func (e *Engine) ExecuteTo(s *Session, text string, out Sink) error {
	stmts, err := sql.Parse(text)
	if err != nil {
		return err
	}
	for _, p := range stmts {
		if err := e.statement(s, p, out); err != nil {
			return err
		}
	}
	return nil
}

func (e *Engine) statement(s *Session, p sql.Parsed, out Sink) error {
	e.single.Lock()
	defer e.single.Unlock()
	t := e.mgr.Begin()
	tag, err := e.run(s, t, p.Stmt, out)
	if err != nil {
		e.mgr.Abort(t)
		return err
	}
	if err := e.mgr.Commit(t); err != nil {
		return err
	}
	return out.Complete(tag)
}

// run executes one statement inside transaction t and returns its tag.
func (e *Engine) run(s *Session, t *txn.Txn, stmt sql.Stmt, out Sink) (string, error) {
	switch st := stmt.(type) {
	case *sql.CreateTableStmt:
		_, err := e.cat.CreateTable(t, st.Name, st.Columns)
		return "CREATE TABLE", err
	case *sql.DropTableStmt:
		ti, err := e.cat.Table(t, st.Name)
		if err != nil {
			return "", err
		}
		return "DROP TABLE", e.cat.DropTable(t, ti)
	case *sql.ExplainStmt:
		n, err := e.plan(t, st.Stmt)
		if err != nil {
			return "", err
		}
		return "EXPLAIN", explain(n, out)
	case *sql.SelectStmt, *sql.InsertStmt, *sql.UpdateStmt, *sql.DeleteStmt:
		n, err := e.plan(t, stmt)
		if err != nil {
			return "", err
		}
		return e.runPlan(t, n, out)
	}
	return "", errs.New(errs.NotSupported, "this statement is not supported yet")
}

func (e *Engine) plan(t *txn.Txn, stmt sql.Stmt) (planner.Node, error) {
	b, err := binder.Bind(stmt, func(name string) (*catalog.TableInfo, error) { return e.cat.Table(t, name) })
	if err != nil {
		return nil, err
	}
	return planner.Plan(b)
}

func explain(n planner.Node, out Sink) error {
	if err := out.Columns(exec.Schema{{Name: "plan", Type: access.TypeVarchar}}); err != nil {
		return err
	}
	for _, line := range planner.Explain(n) {
		if err := out.Row([]access.Value{access.Varchar(line)}); err != nil {
			return err
		}
	}
	return nil
}

func (e *Engine) runPlan(t *txn.Txn, n planner.Node, out Sink) (tag string, err error) {
	op, err := exec.Build(&exec.Context{Txn: t, SortMem: e.cfg.SortMemMB << 20}, n)
	if err != nil {
		return "", err
	}
	verb := "SELECT"
	switch n.(type) {
	case *planner.Insert:
		verb = "INSERT"
	case *planner.Update:
		verb = "UPDATE"
	case *planner.Delete:
		verb = "DELETE"
	}
	defer func() {
		if cerr := op.Close(); err == nil {
			err = cerr
		}
	}()
	if err := op.Open(); err != nil {
		return "", err
	}
	if verb == "SELECT" {
		if err := out.Columns(op.Schema()); err != nil {
			return "", err
		}
	}
	count := int64(0)
	for {
		row, ok, err := op.Next()
		if err != nil {
			return "", err
		}
		if !ok {
			return fmt.Sprintf("%s %d", verb, count), nil
		}
		if verb != "SELECT" {
			count = row.Vals[0].I
			continue
		}
		if err := out.Row(row.Vals); err != nil {
			return "", err
		}
		count++
	}
}

var _ Executor = (*Engine)(nil)
