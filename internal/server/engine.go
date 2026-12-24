// Package server ties the layers together: the engine that executes SQL for a
// session, and the network listener in front of it.
package server

import (
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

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
	"thoth/internal/wal"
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
	dir  string
	log  *slog.Logger
	disk *storage.DiskManager
	pool *buffer.Pool
	wal  *wal.Writer
	ckpt *wal.Checkpointer
	mgr  *txn.Manager
	cat  *catalog.Catalog

	faults    Faults        // tests only
	ckptEvery time.Duration // checkpoint interval

	vacuumSignal chan struct{}
	vacuumMu     sync.Mutex // one vacuum at a time

	stop     chan struct{} // ends the background goroutines
	stopOnce sync.Once
	bg       sync.WaitGroup

	nextSession atomic.Uint64
	sessMu      sync.Mutex
	sessions    map[*Session]bool
}

// Faults lets tests simulate power loss in the data files and the log.
type Faults interface {
	storage.FaultInjector
	wal.FaultInjector
}

func withFaults(f Faults) Option { return func(e *Engine) { e.faults = f } }

// withCheckpointEvery overrides checkpoint_interval_s with a finer interval.
func withCheckpointEvery(d time.Duration) Option { return func(e *Engine) { e.ckptEvery = d } }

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

// OpenEngine opens a data directory, recovering from a crash if needed.
func OpenEngine(dir string, cfg config.Config, opts ...Option) (*Engine, error) {
	e := &Engine{cfg: cfg, dir: dir, log: slog.New(slog.DiscardHandler), sessions: map[*Session]bool{}, stop: make(chan struct{}),
		vacuumSignal: make(chan struct{}, 1),
		ckptEvery:    time.Duration(cfg.CheckpointSeconds) * time.Second}
	for _, o := range opts {
		o(e)
	}
	if err := e.open(); err != nil {
		e.release()
		return nil, err
	}
	return e, nil
}

// redoTarget is where recovery applies the log.
type redoTarget struct {
	*buffer.Pool
	status *txn.StatusTable
}

func (r redoTarget) CreateFile(id uint32) error { return r.Disk().CreateFile(id) }
func (r redoTarget) DropFile(id uint32) error   { return r.ForgetFile(id) }
func (r redoTarget) Ended(txid uint64, committed bool) {
	if committed {
		r.status.Set(txid, txn.Committed)
	} else {
		r.status.Set(txid, txn.Aborted)
	}
}

func (e *Engine) open() error {
	ctl, err := storage.ReadControl(e.dir)
	if err != nil {
		return err
	}
	if e.disk, err = storage.OpenDiskManager(e.dir); err != nil {
		return err
	}
	if e.faults != nil {
		e.disk.Faults = e.faults
	}
	e.pool = buffer.New(e.disk, e.cfg.BufferPoolMB<<20/storage.PageSize)
	status, err := txn.LoadStatusTable(e.dir)
	if err != nil {
		return err
	}
	info, err := wal.Recover(e.dir, ctl, redoTarget{e.pool, status})
	if err != nil {
		return err
	}
	lost := status.Settle(info.NextTxid)
	if info.Clean {
		e.log.Info("the last shutdown was clean")
	} else {
		e.log.Info("recovered from the log", "records", info.Records, "unfinished_transactions", lost, "end_lsn", info.End)
	}
	if e.wal, err = wal.OpenWriter(e.dir, info.End, e.cfg.WALBufferMB<<20, uint64(e.cfg.CheckpointWALMB)<<20); err != nil {
		return err
	}
	if e.faults != nil {
		e.wal.Faults = e.faults
	}
	e.pool.SetLog(e.wal)
	e.mgr = txn.NewManager(info.NextTxid, status)
	e.mgr.SetLog(e.wal)
	e.ckpt = wal.NewCheckpointer(e.wal, e.dir, ckptSource{e}, e.log)
	if err := e.ckpt.Run(false); err != nil {
		return err
	}
	t := e.mgr.Begin()
	if e.cat, err = catalog.Open(e.pool, t, e.wantVacuum); err != nil {
		return err
	}
	if err := e.mgr.Commit(t); err != nil {
		return err
	}
	if err := e.removeOrphans(); err != nil {
		return err
	}
	e.addViews()
	e.bg.Add(2)
	go func() {
		defer e.bg.Done()
		e.ckpt.Loop(e.stop, e.ckptEvery)
	}()
	go func() {
		defer e.bg.Done()
		e.vacuumLoop()
	}()
	return nil
}

// removeOrphans deletes data files the catalog does not know: those of
// tables dropped before the last shutdown, and of CREATE statements that
// never committed. No snapshot from before the start can need them.
func (e *Engine) removeOrphans() error {
	known := e.cat.Files()
	for _, id := range e.disk.FileIDs() {
		if !known[id] {
			e.log.Info("removing an unused data file", "file", id)
			if err := e.pool.DropFile(0, id); err != nil {
				return err
			}
		}
	}
	return nil
}

// ckptSource connects the checkpointer to the engine.
type ckptSource struct{ e *Engine }

func (c ckptSource) Freeze(start func()) (uint64, []uint64) { return c.e.mgr.Freeze(start) }
func (c ckptSource) FlushPages() error {
	if err := c.e.pool.FlushAll(); err != nil {
		return err
	}
	return c.e.disk.SyncAll()
}
func (c ckptSource) SaveStatus() error { return c.e.mgr.StatusTable().Save(c.e.dir) }

// Close shuts down cleanly: open transactions roll back, and a last
// checkpoint leaves nothing to recover. Sessions must have stopped.
func (e *Engine) Close() error {
	e.stopBackground()
	e.sessMu.Lock()
	for s := range e.sessions {
		if s.txn != nil {
			e.mgr.Abort(s.txn)
			s.set(nil, false, false)
		}
	}
	e.sessMu.Unlock()
	err := e.ckpt.Run(true)
	e.release()
	return err
}

func (e *Engine) stopBackground() {
	e.stopOnce.Do(func() { close(e.stop) })
	e.bg.Wait()
}

// release closes files without writing anything.
func (e *Engine) release() {
	if e.mgr != nil {
		e.mgr.Close()
	}
	if e.wal != nil {
		e.wal.Close()
	}
	if e.disk != nil {
		e.disk.Close()
	}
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

// slowQuery is the duration from which a statement is logged.
const slowQuery = time.Second

func clip(s string, n int) string {
	if len(s) > n {
		return s[:n] + "..."
	}
	return s
}

// statement runs one statement: transaction control, or anything else inside
// the session's transaction or one of its own.
func (e *Engine) statement(s *Session, p sql.Parsed, out Sink) error {
	s.setQuery(p.Text)
	began := time.Now()
	defer func() {
		s.setQuery("")
		if d := time.Since(began); d >= slowQuery {
			e.log.Warn("slow query", "session", s.ID, "ms", d.Milliseconds(), "query", clip(p.Text, 1000))
		}
	}()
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
	case *sql.CreateIndexStmt:
		if err := t.Lock(txn.DDLLock, txn.Exclusive); err != nil {
			return "", err
		}
		ti, err := e.table(t, st.Table, txn.Exclusive)
		if err != nil {
			return "", err
		}
		col := ti.Column(st.Column)
		if col < 0 {
			return "", errs.New(errs.UndefinedColumn, "column %q does not exist in %q", st.Column, st.Table)
		}
		_, err = e.cat.CreateIndex(t, ti, st.Name, col, st.Unique)
		return "CREATE INDEX", err
	case *sql.DropIndexStmt:
		if err := t.Lock(txn.DDLLock, txn.Exclusive); err != nil {
			return "", err
		}
		ti, ix, err := e.cat.Index(t, st.Name)
		if err != nil {
			return "", err
		}
		if err := t.Lock(ti.ID, txn.Exclusive); err != nil {
			return "", err
		}
		return "DROP INDEX", e.cat.DropIndex(t, ti, ix)
	case *sql.VacuumStmt:
		if s.InTxn() {
			return "", errs.New(errs.ActiveTransaction, "VACUUM cannot run inside a transaction")
		}
		return "VACUUM", e.vacuum(t, st.Table)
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
