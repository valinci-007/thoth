
# Own database server: design plan

Choices made while building are recorded in [decisions.md](decisions.md). Where the two differ, decisions.md describes what the code does.
 · 
## Purpose, goals and non-goals
We are building Thoth, a single-node relational database server that stores data on disk, survives crashes, runs concurrent transactions and answers a useful subset of SQL over the network. This document is the single source of truth for its high-level design; a coding tool should be able to build it milestone by milestone from this file alone.
Goals
- 
Durable: a committed transaction survives a process crash or power loss (write-ahead log + recovery).
- 
Correct under concurrency: many client connections, snapshot isolation by default.
- 
Real storage engine: fixed-size pages, buffer pool, heap tables, B+tree indexes.
- 
SQL subset: CREATE/DROP TABLE, CREATE/DROP INDEX, INSERT, SELECT (WHERE, ORDER BY, LIMIT, GROUP BY with COUNT/SUM/MIN/MAX/AVG, inner JOIN), UPDATE, DELETE, BEGIN/COMMIT/ROLLBACK, EXPLAIN.
- 
Speaks its own binary protocol, Sphinx, with our own clients: thoth shell and a small Go client package.
- 
Readable code: every layer has a small interface and its own tests.
Non-goals (version 1)
- 
Replication, sharding, clustering or high availability.
- 
Authentication beyond a single configured user/password, TLS, roles or permissions.
- 
Foreign keys, triggers, views, stored procedures, subqueries, outer joins, window functions.
- 
A cost-based optimizer with statistics (a rule-based planner is enough).
- 
Compatibility with existing database tools or drivers (psql, JDBC, BI tools).
## Key decisions at a glance
These are the defaults this plan commits to. Each one can be changed, but later sections assume them.
 | 
Area | 
Decision | 
Why
 | 
Language | 
Go (latest stable), standard library only, no third-party modules; built with go build, tested with go test | 
Goroutines make one-per-connection cheap; byte slices suit page work; ships as one binary
 | 
Data model | 
Relational: tables, typed columns, rows | 
Most useful and well understood
 | 
Column types | 
INT (64-bit), DOUBLE, BOOLEAN, VARCHAR(n) up to 4000 bytes, TIMESTAMP | 
Small set covers most use; fixed and variable length both exercised
 | 
Page size | 
8 KB, fixed | 
Same as Postgres; fits disk and OS page multiples
 | 
Table storage | 
Heap files of slotted pages | 
Simple, supports variable-length rows
 | 
Indexes | 
B+tree, unique and non-unique, single column | 
Covers point lookups and range scans
 | 
Concurrency | 
MVCC, snapshot isolation; row-level write locks | 
Readers never block writers
 | 
Durability | 
Write-ahead log, redo-only recovery; pages with uncommitted changes may be written to disk (steal) | 
MVCC makes undo unnecessary, so recovery is far simpler than full ARIES
 | 
Execution | 
Volcano iterator model (open / next / close) | 
Easy to build and to test one operator at a time
 | 
Planner | 
Rule-based: index scan when a WHERE clause matches an index, else sequential scan; nested-loop or index-nested-loop join | 
Enough for v1
 | 
Protocol | 
Own binary protocol (Sphinx), plus our own shell and Go client package | 
Every piece is ours; the frame format is small enough to build in a day
 | 
Processes | 
One server process, one goroutine per connection, background goroutines for checkpoint, vacuum and deadlock checks | 
Easiest to reason about
Biggest simplification: because old and uncommitted versions are hidden by MVCC visibility, the server never undoes anything. Aborts and crash recovery only mark transactions ABORTED; vacuum removes dead versions later.
## Architecture overview and request flow
A query enters at the top and each layer calls only the one below it; the transaction manager and the WAL sit beside the stack because every layer that changes data uses them.
Life of an UPDATE
- 
The network layer reads a Query message and hands the SQL to the session’s engine.
- 
The parser builds an AST, the binder checks names and types against the catalog, the planner picks an IndexScan or SeqScan.
- 
The executor pulls matching rows; each scan asks the transaction manager whether a version is visible to this snapshot.
- 
For each row, the Update operator sets xmax on the old version and inserts a new one through the heap file and every index.
- 
Each page change is appended to the WAL first, then applied to the page in the buffer pool and the page is marked dirty.
- 
On COMMIT the WAL is flushed to disk and the transaction is marked committed. Dirty pages reach the data files later, at eviction or checkpoint.
## Network layer and wire protocol
Thoth speaks its own binary protocol, Sphinx, over TCP port 5433 (configurable). We build both ends: the server codec and a small client library that thoth shell and the tests use. The trade-off: existing tools such as psql, JDBC drivers or BI tools cannot connect.
Frame format: every message is type (1 byte) + length (4 bytes, big-endian, payload size only) + payload. A string is a 4-byte length + UTF-8 bytes. Frames over 16 MB get an Error and the connection is closed.
 | 
Type | 
Direction | 
Message | 
Payload
 | 
H | 
client → server | 
Hello | 
protocol version (2 bytes, = 1), user, password
 | 
W | 
server → client | 
Welcome | 
server version, session id (8 bytes)
 | 
Q | 
client → server | 
Query | 
SQL text; may hold several statements separated by ;
 | 
D | 
server → client | 
RowDesc | 
column count (2 bytes), then per column: name, type id (1 byte)
 | 
R | 
server → client | 
Row | 
per column: null flag (1 byte), then the value as text if not null
 | 
C | 
server → client | 
Complete | 
command tag, e.g. SELECT 10, INSERT 3, UPDATE 2
 | 
E | 
server → client | 
Error | 
code (5 characters), message
 | 
Z | 
server → client | 
Ready | 
transaction state: I idle, T in a transaction, E failed transaction
 | 
P / O | 
either way | 
Ping / Pong | 
empty; keepalive
 | 
X | 
client → server | 
Bye | 
empty
Type ids: 1 INT, 2 DOUBLE, 3 BOOLEAN, 4 VARCHAR, 5 TIMESTAMP. Values travel as text in v1; a binary value format can come later.
Connection lifecycle
- 
Client connects and sends Hello. The server checks the protocol version and the configured user and password, then sends Welcome + Ready, or Error and closes.
- 
Loop: client sends Query. For each statement the server sends RowDesc + Rows + Complete (SELECT, EXPLAIN), or Complete alone (other statements), or Error, which skips the rest of that Query. Then one Ready.
- 
On Bye or socket close: roll back any open transaction and release the session.
Rules
- 
Error codes are our own 5-character list: 42601 syntax error, 42P01 unknown table, 42703 unknown column, 23505 unique violation, 40001 serialization failure, 40P01 deadlock, 25P02 in failed transaction, 53300 too many connections, 08P01 protocol violation. (The numbers follow the familiar SQLSTATE style so they are easy to read.)
- 
Max connections is configurable (default 64).
- 
Client package API: client.Dial(addr, user, password) (*Conn, error), (*Conn).Query(sql) ([]Result, error), (*Conn).Close() error. A Result holds column names, types and rows, or the command tag.
- 
The password goes over the wire in clear text, so v1 listens on 127.0.0.1 by default.
Session object: holds the connection’s current transaction (or none = autocommit), the failed-transaction flag and settings. Each statement outside BEGIN … COMMIT runs in its own transaction (autocommit).
## Query processing: parser, binder, planner, executor
A SQL string becomes rows in four steps: parse → bind → plan → execute. Each step has its own package and is testable without the network.
1. Lexer and parser (hand-written, recursive descent; no parser generator)
- 
Lexer: keywords (case-insensitive), identifiers (lowercased unless double-quoted), integer/float/string literals (single quotes, '' escapes), operators = <> != < <= > >= + - * / ( ) , ; ., -- comments.
- 
Parser output = an AST of Go structs, e.g. type SelectStmt struct { Items []SelectItem; From *FromClause; Where Expr; GroupBy []Expr; OrderBy []OrderItem; Limit *int64 }.
- 
Expressions: literals, column refs (t.c or c), AND / OR / NOT, comparisons, arithmetic, IS [NOT] NULL, aggregate calls. Operator precedence: OR < AND < NOT < comparison < + - < * / < unary minus.
- 
Syntax errors carry the position and raise SQLSTATE 42601.
2. Binder (semantic analysis)
- 
Resolves table and column names against the catalog, assigns each column ref a (table index, column index), checks types, rejects ambiguous names, and checks that non-aggregated SELECT columns appear in GROUP BY.
- 
Output: a bound statement where every expression has a known result type.
3. Planner (rule-based)
- 
Builds a logical plan tree: Scan → Filter → Join → Aggregate → Sort → Limit → Project.
- 
Rules, applied in order: (a) push WHERE predicates down to the table they touch; (b) if a pushed predicate is col = const or a range on an indexed column, replace SeqScan + Filter with IndexScan; (c) for a JOIN, use IndexNestedLoopJoin when the inner join column has an index, else NestedLoopJoin with the smaller table (by page count) as the inner side; (d) skip Sort when an IndexScan already yields the ORDER BY order.
- 
EXPLAIN <query> returns the physical plan as text rows, one operator per row, indented.
4. Executor (Volcano iterator model)
- 
Every operator implements Open() error, Next() (Tuple, bool, error), Close() error; Next returns false when there are no more rows.
- 
Operators: SeqScan, IndexScan, Filter, Project, NestedLoopJoin, IndexNestedLoopJoin, HashAggregate, Sort (in memory; spills not required in v1, cap configurable, default 64 MB), Limit, Insert, Update, Delete, Values.
- 
Scans apply MVCC visibility (see Transactions) so operators above them only see visible tuples.
- 
DML operators return one row with the affected count; the protocol layer turns it into INSERT 0 n, UPDATE n, DELETE n.
- 
UPDATE = delete old version + insert new version, and update every index on the table.
- 
DDL (CREATE/DROP TABLE/INDEX) bypasses the planner and calls the catalog directly, inside the current transaction.
## Catalog
The catalog is stored in ordinary system tables, so it gets the same durability and MVCC as user data.
 | 
System table | 
Columns | 
File id
 | 
sys_tables | 
table_id, name, heap_file_id, created_txn | 
1
 | 
sys_columns | 
table_id, ordinal, name, type, length, nullable, is_primary_key | 
2
 | 
sys_indexes | 
index_id, table_id, name, column_ordinal, is_unique, index_file_id, root_page_id | 
3
 | 
sys_sequences | 
name, next_value (used for table_id, index_id, file_id) | 
4
- 
On startup, after recovery, the catalog loads all rows into an in-memory cache. DDL writes the system tables first, then updates the cache when its transaction commits.
- 
A PRIMARY KEY column creates a unique B+tree index automatically and implies NOT NULL.
- 
DROP TABLE marks catalog rows deleted; the files are removed by vacuum once no snapshot can still see the table.
- 
DDL takes an exclusive table lock until commit (see Transactions), so a table cannot change shape under a running query.
## Storage engine: files, pages, heap, B+tree
All data lives in 8 KB pages inside per-object files. Every page is addressed by a PageId(fileId, pageNo) and every row by a RecordId(PageId, slotNo).
Data directory
```
data/
  thoth.conf
  control        # 4 KB: magic, format version, last checkpoint LSN, next txn id, clean-shutdown flag, CRC32
  base/
    1.dat 2.dat …  # one file per heap table or index, named by file id
  wal/
    000000000001.log  # WAL segments, 16 MB each
```
Common page header (24 bytes, every page)
 | 
Offset | 
Size | 
Field
 | 
0 | 
8 | 
pageLSN: LSN of the last WAL record that changed this page
 | 
8 | 
4 | 
CRC32 of the page, computed with this field set to 0
 | 
12 | 
1 | 
page type: 1 heap, 2 B+tree leaf, 3 B+tree internal, 4 file meta
 | 
13 | 
1 | 
flags
 | 
14 | 
2 | 
free-space start (end of slot array)
 | 
16 | 
2 | 
free-space end (start of tuple data)
 | 
18 | 
2 | 
slot count
 | 
20 | 
4 | 
type-specific (heap: next page with free space; leaf: right-sibling page no)
Page 0 of every file is a meta page: file type, owner table/index id, page count, and for indexes the root page number.
Heap file (tables)
- 
Slotted pages: slot array grows from the header forward, tuple bytes grow from the page end backward. A slot is 4 bytes: offset (2) + length (2); length 0 means the slot is free.
- 
Deleting a tuple only sets MVCC fields (see Transactions); vacuum reclaims space later and compacts the page.
- 
A free-space map (a small in-memory array per file, rebuilt at startup by scanning headers) gives a page with room for an insert; else append a new page.
- 
Rows larger than one page are rejected in v1 (max row ≈ 8 KB minus header).
Tuple layout
 | 
Field | 
Size
 | 
xmin: id of the inserting transaction | 
8
 | 
xmax: id of the deleting or updating transaction, 0 if live | 
8
 | 
infomask: committed/aborted hint bits for xmin and xmax | 
2
 | 
null bitmap: 1 bit per column | 
ceil(cols / 8)
 | 
column values in schema order: INT/TIMESTAMP 8 bytes, DOUBLE 8, BOOLEAN 1, VARCHAR 2-byte length + UTF-8 bytes; NULL columns take no bytes | 
varies
All multi-byte integers are big-endian. TIMESTAMP is microseconds since 2000-01-01 UTC.
B+tree (indexes)
- 
Key = encoded column value; for non-unique indexes the RecordId is appended so every entry is unique. Keys are encoded as order-preserving bytes so comparison is a plain byte compare (INT: flip sign bit; DOUBLE: standard sortable encoding; VARCHAR: bytes then 0x00 terminator; NULL sorts first).
- 
Leaf page: sorted (key, RecordId) entries + right-sibling pointer for range scans. Internal page: n keys and n+1 child page numbers.
- 
Operations: search(key), rangeScan(lo, hi) iterator, insert(key, rid), delete(key, rid). Splits on overflow; v1 does not merge on underflow (vacuum may rebuild an index later).
- 
Concurrency: latch crabbing. Readers take shared latches top-down and release the parent once the child is latched. Writers take exclusive latches and release ancestors once the child is “safe” (will not split).
- 
Index entries point at heap tuples regardless of version; the scan checks visibility on the heap tuple. A unique check must look at all versions with that key and fail if any is visible or still in progress by another transaction.
- 
Every page change (split included) is logged to the WAL before the page is marked dirty.
## Buffer pool
The buffer pool is the only component that reads or writes data files; everyone else asks it for pages.
- 
Fixed array of frames, size from config (default 128 MB = 16,384 frames). A page table maps PageId → frame.
- 
API: Fetch(id, ModeRead|ModeWrite) pins the page and takes its latch; Unpin(p, dirty) releases both; NewPage(fileID) allocates a page at the file end.
- 
Each frame holds: page bytes, pin count, dirty flag, read/write latch (sync.RWMutex), the id of the transaction that last dirtied it, and recLSN (LSN of the first change since it was last flushed).
- 
Replacement: CLOCK (second chance). A frame can be evicted only when its pin count is 0; a dirty frame is written to disk first, after the WAL flush below.
- 
WAL rule: before writing a dirty page to disk, call wal.flush(page.pageLSN). A page is written with its CRC32 computed; a page read with a bad CRC is a fatal corruption error.
- 
If every frame is pinned, fetch fails with error 53200 out of memory; the transaction aborts.
- 
Data file I/O uses os.File ReadAt/WriteAt; File.Sync() is called only at checkpoints.
## Transactions and concurrency (MVCC)
Every transaction sees a consistent snapshot taken at its first statement; writers create new row versions instead of overwriting, so readers never block writers.
Transaction ids and status
- 
Transaction ids (txid) are 64-bit and increase forever (no wraparound handling needed). 0 = invalid, 1 = bootstrap (catalog rows created at init, always committed).
- 
Transaction status (IN_PROGRESS, COMMITTED, ABORTED) lives in the transaction status table: 2 bits per txid, kept in memory and saved to data/xact at each checkpoint. After a crash, recovery rebuilds statuses newer than the checkpoint from the WAL.
Snapshot = (xmin, xmax, activeSet): every txid < xmin is finished; every txid ≥ xmax had not started; activeSet holds txids in progress when the snapshot was taken.
Visibility rule for tuple T and a transaction with snapshot S and id me:
- 
If T.xmin == me: visible unless T.xmax == me.
- 
Else T is visible only if T.xmin committed and is not in S (not in activeSet and < S.xmax).
- 
And T must not be deleted for this snapshot: T.xmax == 0, or xmax aborted, or xmax is still in progress / in S’s activeSet / ≥ S.xmax.
Set hint bits in the infomask once a status is final, so later scans skip the status lookup.
Writes and conflicts
- 
DELETE/UPDATE of a tuple sets xmax = me on the old version (UPDATE also inserts a new version with xmin = me).
- 
If the target tuple already has an xmax from another transaction: if that one is in progress, wait for it (wait queue keyed by txid); after it finishes, if it committed, fail with 40001 could not serialize access due to concurrent update (first updater wins); if it aborted, proceed.
- 
Deadlock detection: build a wait-for graph every 1 s in a background goroutine; on a cycle, abort the youngest transaction with 40P01.
Locks
- 
Table locks: SHARED for SELECT/INSERT/UPDATE/DELETE, EXCLUSIVE for DDL, held until commit or rollback.
- 
Row-level conflicts are handled by xmax + wait queues, not a lock table.
- 
Short-term page latches (buffer pool) are never held across a wait for another transaction.
Commit / abort
- 
Commit: write a COMMIT WAL record, flush the WAL to that LSN (group commit: batch flushes every 1 ms or when 64 commits are waiting), mark COMMITTED, release locks, wake waiters.
- 
Abort: mark ABORTED and release locks. No undo is needed: its tuple versions are invisible because xmin is aborted, and xmax set by an aborted transaction is ignored. Pages it changed may already be on disk; its versions stay invisible and vacuum cleans them.
- 
After an error inside BEGIN … COMMIT, the session is in failed state: every statement returns 25P02 until ROLLBACK (or COMMIT, which rolls back).
## WAL, checkpoints and crash recovery
Every change to any page is first described in the write-ahead log; recovery replays the log from the last checkpoint, and MVCC makes undo unnecessary.
Why no undo is needed: a version written by a transaction that never committed is invisible to everyone (its xmin is ABORTED), and an xmax set by such a transaction is ignored. So recovery only has to redo, then mark every transaction that was still in progress as ABORTED. This also means the buffer pool may write a page holding uncommitted changes to disk (steal) as long as the WAL rule holds.
Record format
 | 
Field | 
Size
 | 
total length | 
4
 | 
CRC32 of the whole record | 
4
 | 
LSN = byte offset of the record in the log stream | 
8
 | 
txid | 
8
 | 
record type | 
1
 | 
payload | 
varies
Record types
- 
BEGIN, COMMIT, ABORT
- 
PAGE_INIT(pageId, pageType)
- 
HEAP_INSERT(pageId, slot, tupleBytes)
- 
HEAP_SET_XMAX(pageId, slot, xmax)
- 
HEAP_COMPACT(pageId, full page image): written by vacuum
- 
BTREE_INSERT(pageId, position, entryBytes), BTREE_DELETE(pageId, position)
- 
FULL_PAGE_IMAGE(pageId, 8 KB): used for B+tree splits and for the first change to any page after a checkpoint (protects against torn 8 KB writes)
- 
FILE_CREATE(fileId), FILE_DROP(fileId)
- 
CHECKPOINT(redoLSN, nextTxid, activeTxids)
Hint-bit changes are not logged; losing them is harmless.
Writing the log
- 
One WalWriter appends records to an in-memory buffer (default 16 MB) under a mutex and returns the LSN. flush(lsn) writes and fsyncs up to that LSN; group commit batches concurrent flushes.
- 
Segments are 16 MB files named by their first LSN. The writer opens a new segment when the current one fills.
- 
Each page change follows the same order: latch page → append WAL record → apply change → set pageLSN = record LSN → mark dirty → unlatch.
Checkpoint (background, every 5 minutes or after 256 MB of WAL)
- 
redoLSN = current end of log.
- 
Flush every dirty page in the buffer pool (respecting the WAL rule); force each data file.
- 
Save the transaction status table to data/xact (write temp file, fsync, rename).
- 
Append CHECKPOINT(redoLSN, …) and flush it.
- 
Rewrite the control file with the new checkpoint LSN (temp file + fsync + rename + fsync directory).
- 
Delete WAL segments that end before redoLSN.
Recovery (at startup, before accepting connections)
- 
Read control; if the clean-shutdown flag is set and the log ends at the checkpoint, skip to step 5.
- 
Read the checkpoint record; load data/xact.
- 
Redo: scan the log from redoLSN to the last record with a valid CRC (a bad or partial record = end of log). For each page record, fetch the page and apply it only if page.pageLSN < record.LSN. Track BEGIN/COMMIT/ABORT to update statuses.
- 
Mark every transaction with no COMMIT or ABORT as ABORTED.
- 
Run a checkpoint, clear the clean-shutdown flag, open the listener.
Clean shutdown (SIGTERM or thoth stop): stop accepting connections, wait up to 30 s for sessions, roll back the rest, checkpoint, set the clean-shutdown flag.
## Vacuum, config, CLI and observability
Vacuum removes dead row versions so tables do not grow forever.
- 
Horizon = the oldest xmin among all active snapshots. A tuple is dead when its xmax committed before the horizon, or its xmin aborted.
- 
A background goroutine wakes every 60 s and vacuums any table whose dead-tuple counter (kept in memory, bumped on delete/update/abort) passed 20% of its rows. VACUUM [table] runs it on demand.
- 
Per page: take the write latch, delete index entries that point to dead tuples, free their slots, compact the page (logged as HEAP_COMPACT), update the free-space map.
- 
Also removes files of dropped tables once the drop is older than the horizon.
Configuration (data/thoth.conf, key = value; every key can be overridden with --key=value)
 | 
Key | 
Default
 | 
port | 
5433
 | 
listen_address | 
127.0.0.1
 | 
max_connections | 
64
 | 
buffer_pool_mb | 
128
 | 
wal_buffer_mb | 
16
 | 
checkpoint_interval_s | 
300
 | 
checkpoint_wal_mb | 
256
 | 
sort_mem_mb | 
64
 | 
user / password | 
thoth / thoth
 | 
log_level | 
INFO
Command line (single binary)
- 
thoth init --data ./data: create the data directory, control file, system tables and default config.
- 
thoth start --data ./data: recover, then serve. thoth stop --data ./data: clean shutdown via a PID file.
- 
thoth shell --port 5433: the interactive client; reads SQL and prints results as tables.
Observability
- 
Structured logs to data/log/thoth.log (startup, recovery progress, checkpoints, slow queries over 1 s, errors).
- 
System views queryable with SQL: sys_stats (buffer hit rate, pages read/written, WAL bytes, commits, aborts), sys_sessions (connection, txid, state, current query), sys_locks (waits).
## Repository layout and module contracts
One Go module with no third-party dependencies (go.mod has no require lines). One package per layer; a layer may import only the layers below it.
```
thoth/
  go.mod                # module thoth
  cmd/thoth/main.go    # subcommands: init, start, stop, shell
  client/               # public Go client package (used by the shell and integration tests)
  internal/
    wire/      # Sphinx frame codec, shared by server and client
    server/    # listener, per-connection goroutine, Session
    sql/       # lexer, parser, ast (structs)
    binder/    # name and type resolution, bound statements, types
    planner/   # rule-based planner, physical plan, EXPLAIN
    exec/      # Operator interface + one file per operator
    catalog/   # Catalog, TableInfo, ColumnInfo, IndexInfo
    txn/       # TxnManager, Snapshot, visibility, status table, wait queues, deadlock detector, table locks
    access/    # heap file, tuple codec, B+tree, key codec, free-space map, vacuum
    buffer/    # BufferPool, Frame, CLOCK replacer
    storage/   # disk manager, page layout, control file
    wal/       # writer, record types, reader, recovery, checkpointer
  testdata/sql/         # golden-file SQL tests
```
Tests live next to the code (*_test.go) and run with go test ./.... Logging uses the standard library’s log/slog.
Key interfaces (names and signatures the code must keep)
```
type BufferPool interface {
    Fetch(id PageID, mode Mode) (*Page, error) // pins + latches
    Unpin(p *Page, dirty bool)
    NewPage(fileID uint32) (*Page, error)
    FlushAll() error
}
type WAL interface {
    Append(r Record) (LSN, error)
    Flush(lsn LSN) error
    FlushedLSN() LSN
}
type TxnManager interface {
    Begin() *Txn
    Commit(t *Txn) error
    Abort(t *Txn) error
    Snapshot(t *Txn) Snapshot
}
type HeapFile interface {
    Insert(t *Txn, tuple []byte) (RecordID, error)
    MarkDeleted(t *Txn, rid RecordID) error
    Scan(t *Txn) TupleIterator
    Get(t *Txn, rid RecordID) ([]byte, error)
}
type BTree interface {
    Insert(key []byte, rid RecordID) error
    Delete(key []byte, rid RecordID) error
    Range(lo []byte, loInc bool, hi []byte, hiInc bool) EntryIterator
}
type Operator interface {
    Open() error
    Next() (Tuple, bool, error) // false = no more rows
    Close() error
    Schema() Schema
}
type Engine interface {
    Execute(s *Session, sql string) ([]Result, error) // used by the server and by tests
}
```
Engine.Execute is the seam that lets every SQL test run in-process, without sockets. Page latches are sync.RWMutex; waiting for another transaction uses channels.
## Testing strategy
Every milestone ships with tests that pass before the next milestone starts; go test ./... must stay green.
 | 
Level | 
What it covers | 
How
 | 
Unit | 
Page layout, tuple and key codecs, slotted page ops, CLOCK replacer, lexer, parser, visibility rule | 
Go testing package, table-driven cases; fuzz tests (go test -fuzz) for codecs (encode then decode equals input; key byte order matches value order)
 | 
Component | 
Buffer pool eviction, B+tree with 100k random inserts/deletes checked against a sorted reference map, WAL append/read, recovery | 
Temp data directories, deterministic random seeds
 | 
SQL | 
Each statement type, errors and SQLSTATEs, EXPLAIN output | 
Golden-file tests in testdata/sql/*.sql with expected output files, run through Engine.Execute
 | 
Concurrency | 
Snapshot isolation anomalies (no dirty read, no non-repeatable read, lost update rejected with 40001), deadlock detection | 
Several sessions driven step by step from one test goroutine
 | 
Crash | 
Durability of committed work, no trace of uncommitted work | 
A harness kills the server process (kill -9) at random points during a write workload, restarts it and checks invariants (e.g. a bank-transfer table whose total never changes)
 | 
Protocol | 
The shell and the client package connect, run queries, read errors; malformed frames are rejected | 
Integration tests through the client package against a running server; fuzz the frame decoder
A FaultInjector hook in DiskManager and WalWriter (enabled only in tests) can drop or tear writes to simulate power loss.
## Build milestones with acceptance criteria
Build bottom-up in this order. Each milestone is done only when its acceptance check passes.
- 
M1 Pages and disk. DiskManager, page header, CRC, control file, thoth init.
- 
Done when: a page written, then read after reopening the file, is byte-identical; a flipped byte is detected by CRC.
- 
M2 Buffer pool. Frames, pin/unpin, latches, CLOCK eviction.
- 
Done when: 10x more pages than frames can be written and read back correctly from 8 goroutines.
- 
M3 Heap files and tuples. Slotted pages, tuple codec, free-space map, sequential scan (no MVCC yet).
- 
Done when: 1M rows of mixed types round-trip; deleted slots are reused.
- 
M4 SQL front end, single user. Lexer, parser, binder, catalog in system tables, SeqScan/Filter/Project/Insert/Delete/Update/Sort/Limit, Engine.Execute.
- 
Done when: golden-file tests for CREATE TABLE, INSERT, SELECT … WHERE … ORDER BY … LIMIT, UPDATE, DELETE pass in-process.
- 
M5 Network. Sphinx protocol, client package, thoth shell, sessions, thoth start/stop.
- 
Done when: thoth shell can create a table, insert and select; errors show their codes; a fuzz run of the frame decoder finds no crash.
- 
M6 Transactions and MVCC. Txids, status table, snapshots, visibility, BEGIN/COMMIT/ROLLBACK, conflicts, wait queues, deadlock detection, table locks.
- 
Done when: the concurrency test suite passes, including lost-update rejection (40001) and deadlock abort (40P01).
- 
M7 WAL and recovery. WAL writer, all record types, full page images, checkpoint, redo recovery.
- 
Done when: the kill -9 crash harness runs 1,000 crashes with zero lost commits and zero visible uncommitted rows.
- 
M8 B+tree indexes. Key codec, B+tree with latch crabbing, CREATE INDEX, PRIMARY KEY, unique checks, IndexScan in the planner.
- 
Done when: B+tree matches a sorted reference map over 100k random ops from 4 goroutines; EXPLAIN shows IndexScan for an indexed equality; a point lookup on 1M rows reads under 10 pages.
- 
M9 Joins and aggregates. NestedLoopJoin, IndexNestedLoopJoin, HashAggregate, GROUP BY, EXPLAIN.
- 
Done when: golden-file tests for 2-table joins and grouped aggregates pass.
- 
M10 Vacuum and operations. Vacuum, dropped-file cleanup, system views, config file, slow-query log.
- 
Done when: a table updated 1M times stays within 2x its live size after vacuum; sys_stats reports buffer hit rate.
M1 to M5 give a working, non-durable SQL server you can talk to. M6 to M8 make it a real database. M9 and M10 make it pleasant to use.
## Instructions for the coding tool and open questions
How to use this document
- 
Read the whole document once, then build one milestone at a time, in order. Do not start a milestone until the previous one’s acceptance check passes.
- 
Keep the package layout, interfaces, on-disk formats and WAL record formats exactly as written. If something here is ambiguous or seems wrong, stop and ask instead of guessing; record the answer in docs/decisions.md.
- 
Write tests with the code, never after. Keep go test ./... green after every change.
- 
Use only the Go standard library: no third-party modules, at runtime or in tests.
- 
Keep this document as docs/DESIGN.md in the repo and update it when a design decision changes.
Open questions (decide before or during the named milestone)
- 
M4: should identifiers be case-sensitive when quoted, like Postgres? (Current plan: yes.)
- 
M5: the login sends the password in clear text; is that fine for a local-only v1, or do we add a challenge-response login now?
- 
M6: is snapshot isolation enough, or is SERIALIZABLE needed later?
- 
M8: do we need multi-column indexes in v1?
- 
Later: rows larger than a page (overflow pages), prepared statements and binary values in Sphinx, a cost-based planner with table statistics.