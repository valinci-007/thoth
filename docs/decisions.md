# Decisions

Answers to the plan's open questions and to points the plan left open, recorded as they were made.
Nothing here changes an on-disk format, a WAL record or a wire message from the plan.

## Layout

- Dependency order, top to bottom: `server`, `exec`, `planner`, `binder`, `sql`, `catalog`, `access`, `txn`, `buffer`, `wal`, `storage`. Two small support packages sit beside them: `errs` (coded errors) and `config`.
- `Engine` and `Session` live in `internal/server`; the `Execute` seam is the `Executor` interface.
- Expression evaluation lives in `binder` with the bound expression types; value types and their encodings live in `access`.

## M2 Buffer pool

- Every page change goes through `Pool.Change`, which applies a WAL record to the page. Redo uses the same function, so recovery repeats exactly what happened.
- A frame is marked dirty just before its WAL record is appended (the plan says after). Otherwise a checkpoint that starts between the two could miss the page.
- A full pool waits up to about 50 ms for a pin to go away before it fails with 53200.

## M3 Heap and tuples

- The free-space map is built when a table is first written, not for every table at startup.
- The header's "next page with free space" field stays 0: the in-memory map does that job.
- Strings cannot contain a zero byte (22021), because the index key encoding ends strings with one.

## M4 SQL

- Quoted identifiers are case-sensitive, unquoted ones are lowercased (the plan's proposal).
- The command tag for INSERT is `INSERT n`, as in the protocol table, not `INSERT 0 n`.
- Types are strict. INT widens to DOUBLE, and a string literal is read as a TIMESTAMP where one is needed. Nothing else converts by itself.
- NULLs sort first, in ORDER BY as in index keys.
- `TIMESTAMP '...'` literals, column aliases, `t.*`, GROUP BY / ORDER BY by position, and SELECT without FROM are accepted. HAVING, DISTINCT, OFFSET, IN, LIKE, BETWEEN, DEFAULT and INSERT ... SELECT are not part of v1.
- All statements of one Query are parsed before the first one runs, so a syntax error anywhere means nothing ran.
- Extra error codes beyond the plan's list are in `internal/errs`.
- Ids of user tables, indexes and files start at 16.

## M5 Network

- The clear-text password stays for v1, as planned: the server listens on 127.0.0.1 by default. A challenge-response login would be the first change before listening more widely.
- 28P01 (wrong user or password) joins the error code list.
- The first frame of a connection may be at most 64 KB, since the client has not logged in yet.
- `thoth start` runs in the foreground. The PID file `data/thoth.pid` is also a lock, so two servers cannot open the same directory. The lock works on macOS and Linux.
- At shutdown, idle sessions close at once. Sessions that are running a statement or are inside a transaction get up to 30 s.
- `thoth shell` also takes `-c "SQL"` and piped input, and exits with status 1 if a statement failed.

## M6 Transactions

- Snapshot isolation only, as planned. Write skew between two transactions that read the same rows and write different ones is therefore possible; SERIALIZABLE is left for later.
- The snapshot is taken at the first statement, after that statement has its table locks.
- DDL is serialized by one extra lock (id 0) held until commit, and the catalog reads its own tables with the newest committed snapshot.
- An error inside BEGIN ... COMMIT ends the transaction at once, so its locks go early; the session stays in the failed state until ROLLBACK or COMMIT.
- BEGIN inside a transaction is an error (25001), and COMMIT or ROLLBACK outside one too (25P01).
- Hint bits never mark a page dirty. A page written only because of hints could tear on power loss with no full page image in the log to repair it.

## M7 Log and recovery

- The log starts at LSN 1. A record never crosses a 16 MB segment, so segments can be slightly shorter than that.
- The high bit of the record type byte means "the next record belongs to the same atomic group". Recovery applies a group only when all of it reached the disk. A full page image and the change that follows it form a group, and so do the pages of a B+tree split. Record layouts are otherwise as in the plan.
- A transaction writes its BEGIN record at its first change. Read-only transactions never touch the log.
- Group commit: whoever flushes writes for everyone who is waiting. The extra 1 ms (or 64 commits) wait applies only when at least five transactions are active; with fewer, waiting would only add delay.
- Before redo, recovery cuts the unusable tail off the log and forces the rest to disk. Otherwise a second crash could lose log records whose pages had already been written.
- After redo, transaction ids from the next free one on are cleared in the status table. `data/xact` can be newer than the checkpoint that recovery starts from, and those ids are handed out again. (The power-loss test found this.)
- A checkpoint waits for commits that are between their COMMIT record and their status change.
- Once a log write or fsync fails, every later commit and page write fails too, until a restart.
- At startup, data files that no committed catalog row mentions are deleted.
- Two crash tests: `TestKillDashNine` kills a real server process, and `TestPowerLoss` also loses, keeps or tears every write that was not forced to disk. `THOTH_CRASHES=1000 go test ./internal/server -run 'KillDashNine|PowerLoss' -v` runs the full check.

## M8 Indexes

- Single-column indexes only, as planned; `CREATE INDEX i ON t (a, b)` answers 0A000.
- The root of a B+tree always stays on page 1. When it splits, its content moves to two new pages below it. So `root_page_id` in `sys_indexes` never changes, and no reader has to look the root up.
- The flags byte of a B+tree page holds its level (0 = leaf).
- Every entry carries the record id, in unique indexes too: with MVCC, several versions of a row share a key. Uniqueness is checked under a lock on the key (64 per index), against the current state of the transactions rather than the snapshot, as the plan asks.
- A leaf that splits at its right end stays full, so ascending keys give full pages.
- CREATE INDEX sorts all entries and builds the tree bottom up.
- An INT column compared with a DOUBLE constant is compared as DOUBLE and does not use the index.
- The index behind a PRIMARY KEY is named `<table>_pkey` and cannot be dropped on its own.

## M9 Joins and aggregates

- Tables join left to right. For each one the planner first looks for an index on the joined table, then (for the first join) for one on the first table with the roles swapped, and only then falls back to a nested loop with the smaller table inside.
- A nested-loop join keeps the inner rows in memory after the first pass, up to `sort_mem_mb`. Beyond that it reads the inner side again for each outer row.
- Conditions on the inner table alone show up on the join in EXPLAIN when the join uses an index, because they run on the joined row.
- SUM of INT is INT and reports an overflow (22003); AVG is always DOUBLE. Aggregates skip NULLs, and without rows all but COUNT return NULL.

## M10 Vacuum and operations

- The background vacuum looks at every table once a minute, as planned. It also wakes as soon as a table passes the threshold (more than 50 dead versions and more than 20% of its rows). Waiting a full minute would let a busy table grow far beyond twice its live size.
- Vacuum frees space for reuse, but it does not shrink files. Giving trailing pages back would need a WAL record type that the plan does not have.
- For each page, vacuum notes the dead versions, deletes their index entries and then frees the slots, without holding the page latch in between. Dead versions stay dead, and holding the latch while going into an index could deadlock with a reader. After a crash in between, a dead version can lack its index entry until the next vacuum; that is harmless.
- `VACUUM` cannot run inside a transaction (25001).
- Table names that start with `sys_` are reserved.
- `sys_stats` is one row of counters since the server started. `sys_locks` has one row per waiting transaction and transaction in its way.
