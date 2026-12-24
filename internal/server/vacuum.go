package server

import (
	"time"

	"thoth/internal/access"
	"thoth/internal/catalog"
	"thoth/internal/txn"
)

// vacuumInterval is how often the background vacuum looks at every table. It
// also wakes as soon as a table passes the threshold, or a table under heavy
// updates could grow a lot within one interval.
const vacuumInterval = time.Minute

// wantVacuum wakes the background vacuum.
func (e *Engine) wantVacuum() {
	select {
	case e.vacuumSignal <- struct{}{}:
	default:
	}
}

func (e *Engine) vacuumLoop() {
	tick := time.NewTicker(vacuumInterval)
	defer tick.Stop()
	for {
		woken := false
		select {
		case <-e.stop:
			return
		case <-tick.C:
		case <-e.vacuumSignal:
			woken = true
		}
		if err := e.autoVacuum(woken); err != nil {
			e.log.Error("background vacuum failed", "err", err)
		}
	}
}

// autoVacuum vacuums the tables that need it. A table somebody has locked
// exclusively is left for the next time.
func (e *Engine) autoVacuum(woken bool) error {
	e.vacuumMu.Lock()
	defer e.vacuumMu.Unlock()
	list := e.mgr.Begin()
	tables := append(e.cat.Tables(list), e.cat.SystemTables()...)
	e.mgr.Commit(list)
	for _, ti := range tables {
		select {
		case <-e.stop:
			return nil
		default:
		}
		if !ti.Heap.NeedsVacuum(woken) {
			continue
		}
		t := e.mgr.Begin()
		var err error
		if t.TryLock(ti.ID, txn.Shared) {
			// Look again under the lock: it may be gone or have new indexes.
			if now, lerr := e.cat.Table(t, ti.Name); lerr == nil && now.ID == ti.ID {
				err = e.vacuumTable(t, now)
			}
		}
		e.mgr.Commit(t)
		if err != nil {
			return err
		}
	}
	return e.removeDropped()
}

// vacuum runs the VACUUM statement for one table or all of them.
func (e *Engine) vacuum(t *txn.Txn, name string) error {
	tables := append(e.cat.Tables(t), e.cat.SystemTables()...)
	if name != "" {
		ti, err := e.cat.Table(t, name)
		if err != nil {
			return err
		}
		if ti.Heap == nil {
			return nil // a system view
		}
		tables = []*catalog.TableInfo{ti}
	}
	for _, ti := range tables {
		// Each table is locked only while it is vacuumed.
		one := e.mgr.Begin()
		now, err := e.table(one, ti.Name, txn.Shared)
		if err == nil {
			e.vacuumMu.Lock()
			err = e.vacuumTable(one, now)
			e.vacuumMu.Unlock()
		} else if name == "" {
			err = nil // dropped meanwhile
		}
		e.mgr.Commit(one)
		if err != nil {
			return err
		}
	}
	return e.removeDropped()
}

func (e *Engine) vacuumTable(t *txn.Txn, ti *catalog.TableInfo) error {
	began := time.Now()
	var ixs []access.VacuumIndex
	for _, ix := range ti.Indexes {
		ixs = append(ixs, access.VacuumIndex{Col: ix.Col, Tree: ix.Tree})
	}
	n, err := access.Vacuum(t, ti.Heap, ti.Cols, ixs)
	e.log.Debug("vacuum", "table", ti.Name, "removed", n, "pages", ti.Heap.Pages(), "ms", time.Since(began).Milliseconds())
	return err
}

// removeDropped deletes the files of tables and indexes whose drop is older
// than every snapshot.
func (e *Engine) removeDropped() error {
	for _, id := range e.cat.TakeDropped(e.mgr.Horizon()) {
		if !e.disk.FileExists(id) {
			continue // its CREATE failed before the file was made
		}
		if err := e.pool.DropFile(0, id); err != nil {
			return err
		}
	}
	return nil
}
