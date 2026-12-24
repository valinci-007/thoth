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

	dir string

	nextSession atomic.Uint64
	sessMu      sync.Mutex
	sessions    map[*Session]bool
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
	e := &Engine{cfg: cfg, dir: dir, disk: disk, log: slog.New(slog.DiscardHandler), sessions: map[*Session]bool{}}
	for _, o := range opts {
		o(e)
	}
	e.pool = buffer.New(disk, cfg.BufferPoolMB<<20/storage.PageSize)
	status, err := txn.LoadStatusTable(dir)
	if err != nil {
		disk.Close()
		return nil, err
	}
	e.mgr = txn.NewManager(ctl.NextTxid, status)
	t := e.mgr.Begin()
	if e.cat, err = catalog.Open(e.pool, t); err != nil {
		e.mgr.Close()
		disk.Close()
		return nil, err
	}
	return e, e.mgr.Commit(t)
}

// Close writes everything out.
func (e *Engine) Close() error {
	e.mgr.Close()
	if err := e.pool.FlushAll(); err != nil {
		return err
	}
	if err := e.disk.SyncAll(); err != nil {
		return err
	}
	if err := e.mgr.StatusTable().Save(e.dir); err != nil {
		return err
	}
	if err := storage.WriteControl(e.dir, &storage.Control{Version: storage.FormatVersion, NextTxid: e.mgr.NextID(), CleanShutdown: true}); err != nil {
		return err
	}
	return e.disk.Close()
}

// Session is one client's state.
type Session struct {
	ID     uint64
	Remote string

	mu     sync.Mutex // the fields below are read by other sessions
	txn    *txn.Txn   // the running transaction, or nil
	block  bool       // inside BEGIN ... COMMIT
	failed bool       // the block had an error; only ROLLBACK or COMMIT help
	query  string     // the statement being executed
}

// NewSession starts a session.
func (e *Engine) NewSession() *Session {
	s := &Session{ID: e.nextSession.Add(1)}
	e.sessMu.Lock()
	e.sessions[s] = true
	e.sessMu.Unlock()
	return s
}

// EndSession rolls back an open transaction and forgets the session.
func (e *Engine) EndSession(s *Session) {
	if s.txn != nil {
		e.mgr.Abort(s.txn)
		s.set(nil, false, false)
	}
	e.sessMu.Lock()
	delete(e.sessions, s)
	e.sessMu.Unlock()
}

// Cancel makes a session's running statement fail soon.
func (e *Engine) Cancel(s *Session) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.txn != nil {
		s.txn.Cancel(errs.New(errs.Shutdown, "the server is shutting down"))
	}
}

func (s *Session) set(t *txn.Txn, block, failed bool) {
	s.mu.Lock()
	s.txn, s.block, s.failed = t, block, failed
	s.mu.Unlock()
}

func (s *Session) setQuery(q string) {
	s.mu.Lock()
	s.query = q
	s.mu.Unlock()
}

// InTxn reports whether the session is inside BEGIN ... COMMIT.
func (s *Session) InTxn() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.block
}

// State is the transaction state byte that Ready carries.
func (s *Session) State() byte {
	s.mu.Lock()
	defer s.mu.Unlock()
	switch {
	case s.failed:
		return wire.StateFailed
	case s.block:
		return wire.StateInTxn
	}
	return wire.StateIdle
}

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

// statement runs one statement: transaction control, or anything else inside
// the session's transaction or one of its own.
func (e *Engine) statement(s *Session, p sql.Parsed, out Sink) error {
	s.setQuery(p.Text)
	defer s.setQuery("")
	switch p.Stmt.(type) {
	case *sql.BeginStmt:
		if s.failed {
			break
		}
		if s.block {
			return e.fail(s, errs.New(errs.ActiveTransaction, "already inside a transaction"))
		}
		s.set(e.mgr.Begin(), true, false)
		return out.Complete("BEGIN")
	case *sql.CommitStmt, *sql.RollbackStmt:
		if !s.block {
			return errs.New(errs.NoActiveTransaction, "there is no transaction to end")
		}
		t, failed := s.txn, s.failed
		s.set(nil, false, false)
		if _, commit := p.Stmt.(*sql.CommitStmt); commit && !failed {
			if err := e.mgr.Commit(t); err != nil {
				return err
			}
			return out.Complete("COMMIT")
		}
		if t != nil {
			e.mgr.Abort(t)
		}
		return out.Complete("ROLLBACK")
	}
	if s.failed {
		return errs.New(errs.FailedTransaction, "the transaction has failed; end it with ROLLBACK")
	}
	if s.block {
		tag, err := e.run(s, s.txn, p.Stmt, out)
		if err != nil {
			return e.fail(s, err)
		}
		return out.Complete(tag)
	}
	t := e.mgr.Begin()
	s.set(t, false, false)
	defer s.set(nil, false, false)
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

// fail ends the transaction of a BEGIN block after an error. Its locks go at
// once; the session stays in the failed state until ROLLBACK or COMMIT.
func (e *Engine) fail(s *Session, err error) error {
	e.mgr.Abort(s.txn)
	s.set(nil, true, true)
	return err
}

// table finds a table and locks it for reading or changing rows.
func (e *Engine) table(t *txn.Txn, name string, mode txn.LockMode) (*catalog.TableInfo, error) {
	for {
		ti, err := e.cat.Table(t, name)
		if err != nil || ti.Heap == nil {
			return ti, err
		}
		if err := t.Lock(ti.ID, mode); err != nil {
			return nil, err
		}
		// It may have been dropped or changed while we waited.
		now, err := e.cat.Table(t, name)
		if err != nil || now.ID == ti.ID {
			return now, err
		}
	}
}

// run executes one statement inside transaction t and returns its tag.
func (e *Engine) run(s *Session, t *txn.Txn, stmt sql.Stmt, out Sink) (string, error) {
	if err := t.Err(); err != nil {
		return "", err
	}
	switch st := stmt.(type) {
	case *sql.CreateTableStmt:
		if err := t.Lock(txn.DDLLock, txn.Exclusive); err != nil {
			return "", err
		}
		ti, err := e.cat.CreateTable(t, st.Name, st.Columns)
		if err != nil {
			return "", err
		}
		return "CREATE TABLE", t.Lock(ti.ID, txn.Exclusive)
	case *sql.DropTableStmt:
		if err := t.Lock(txn.DDLLock, txn.Exclusive); err != nil {
			return "", err
		}
		ti, err := e.table(t, st.Name, txn.Exclusive)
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
	b, err := binder.Bind(stmt, func(name string) (*catalog.TableInfo, error) { return e.table(t, name, txn.Shared) })
	if err != nil {
		return nil, err
	}
	t.Snapshot() // taken at the first statement, once it holds its table locks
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
