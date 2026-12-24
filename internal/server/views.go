package server

import (
	"sort"

	"thoth/internal/access"
)

func column(name string, typ access.Type) access.Column {
	c := access.Column{Name: name, Type: typ, Nullable: true}
	if typ == access.TypeVarchar {
		c.Len = access.MaxVarchar
	}
	return c
}

// addViews registers the system views sys_stats, sys_sessions and sys_locks.
func (e *Engine) addViews() {
	const (
		tInt = access.TypeInt
		tStr = access.TypeVarchar
	)
	n := func(u uint64) access.Value { return access.Int(int64(u)) }

	e.cat.AddView("sys_stats", []access.Column{
		column("buffer_hits", tInt), column("buffer_misses", tInt), column("buffer_hit_rate", access.TypeDouble),
		column("pages_read", tInt), column("pages_written", tInt), column("wal_bytes", tInt), column("wal_syncs", tInt),
		column("commits", tInt), column("aborts", tInt),
	}, func() [][]access.Value {
		hits, misses := e.pool.Hits.Load(), e.pool.Misses.Load()
		rate := access.Null(access.TypeDouble)
		if hits+misses > 0 {
			rate = access.Double(float64(hits) / float64(hits+misses))
		}
		return [][]access.Value{{n(hits), n(misses), rate, n(e.disk.Reads.Load()), n(e.disk.Writes.Load()),
			n(e.wal.Bytes.Load()), n(e.wal.Syncs.Load()), n(e.mgr.Commits.Load()), n(e.mgr.Aborts.Load())}}
	})

	e.cat.AddView("sys_sessions", []access.Column{
		column("session_id", tInt), column("remote", tStr), column("txid", tInt), column("state", tStr), column("query", tStr),
	}, func() [][]access.Value {
		var rows [][]access.Value
		e.sessMu.Lock()
		defer e.sessMu.Unlock()
		for s := range e.sessions {
			s.mu.Lock()
			txid, query, state := access.Null(tInt), access.Null(tStr), "idle"
			if s.txn != nil {
				txid = n(s.txn.ID)
			}
			switch {
			case s.query != "":
				state = "active"
				query = access.Varchar(clip(s.query, 1000))
			case s.failed:
				state = "failed transaction"
			case s.block:
				state = "idle in transaction"
			}
			rows = append(rows, []access.Value{n(s.ID), access.Varchar(s.Remote), txid, access.Varchar(state), query})
			s.mu.Unlock()
		}
		sort.Slice(rows, func(i, j int) bool { return rows[i][0].I < rows[j][0].I })
		return rows
	})

	// One row per blocked transaction and transaction in its way. table_id and
	// mode are NULL when it waits for a row.
	e.cat.AddView("sys_locks", []access.Column{
		column("txid", tInt), column("waits_for", tInt), column("table_id", tInt), column("mode", tStr),
	}, func() [][]access.Value {
		var rows [][]access.Value
		for _, w := range e.mgr.Waits() {
			table, mode := access.Null(tInt), access.Null(tStr)
			if w.Mode != 0 {
				table, mode = access.Int(int64(w.Table)), access.Varchar(w.Mode.String())
			}
			for _, h := range w.Holders {
				rows = append(rows, []access.Value{n(w.Txid), n(h), table, mode})
			}
		}
		return rows
	})
}
