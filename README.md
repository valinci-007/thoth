# Thoth

A single-node relational database server, written in Go with only the standard library.

It stores tables and B+tree indexes in 8 KB pages, runs concurrent transactions with snapshot isolation, survives crashes with a write-ahead log, and answers a useful subset of SQL. It speaks its own binary protocol, Sphinx, and comes with its own shell and Go client.

## Try it

You need Go 1.24 or newer.

```sh
go build -o bin/thoth ./cmd/thoth
bin/thoth init --data ./data
bin/thoth start --data ./data
```

In a second terminal:

```sh
bin/thoth shell
```

```sql
CREATE TABLE city (id INT PRIMARY KEY, name VARCHAR(20));
CREATE TABLE person (id INT PRIMARY KEY, name VARCHAR(20), city_id INT);
INSERT INTO city VALUES (1, 'Lisbon'), (2, 'Kyoto');
INSERT INTO person VALUES (1, 'asha', 1), (2, 'ravi', 2), (3, 'mei', 2);
SELECT c.name, COUNT(*) AS people
  FROM person p JOIN city c ON p.city_id = c.id
  GROUP BY c.name ORDER BY people DESC;
EXPLAIN SELECT p.name FROM person p JOIN city c ON p.city_id = c.id WHERE p.id = 2;
```

Stop the server with Ctrl-C, or with `bin/thoth stop --data ./data`.

## SQL

- `CREATE TABLE`, `DROP TABLE`, `CREATE [UNIQUE] INDEX`, `DROP INDEX`
- `INSERT ... VALUES`, `UPDATE`, `DELETE`
- `SELECT` with `WHERE`, inner `JOIN ... ON`, `GROUP BY`, `ORDER BY`, `LIMIT`, and `COUNT`, `SUM`, `MIN`, `MAX`, `AVG`
- `BEGIN`, `COMMIT`, `ROLLBACK`, `EXPLAIN`, `VACUUM`
- Types: `INT` (64-bit), `DOUBLE`, `BOOLEAN`, `VARCHAR(n)` up to 4000 bytes, `TIMESTAMP`
- System tables and views: `sys_tables`, `sys_columns`, `sys_indexes`, `sys_stats`, `sys_sessions`, `sys_locks`

## Use it from Go

```go
conn, err := client.Dial("127.0.0.1:5433", "thoth", "thoth")
results, err := conn.Query("SELECT id, name FROM person")
```

The package is `thoth/client`; [client/client.go](client/client.go) has the whole API.

## Test it

```sh
go test ./...                 # everything, about half a minute
go test -race -short ./...    # with the race detector
```

The crash tests kill a real server with `kill -9`, and simulate power loss that drops or tears writes. The full check runs 1,000 crashes of each kind:

```sh
THOTH_CRASHES=1000 go test ./internal/server -run 'KillDashNine|PowerLoss' -v
```

## How it is built

| Package | What it does |
| --- | --- |
| `cmd/thoth` | the `init`, `start`, `stop` and `shell` commands |
| `client` | Go client |
| `internal/server` | network listener, sessions, engine, background vacuum, system views |
| `internal/wire` | Sphinx frames |
| `internal/sql` | lexer, parser, syntax tree |
| `internal/binder` | names and types, bound expressions |
| `internal/planner` | rule-based planner, `EXPLAIN` |
| `internal/exec` | one operator per file |
| `internal/catalog` | table and index definitions, kept in system tables |
| `internal/access` | tuples, heap files, B+tree, vacuum |
| `internal/txn` | transactions, snapshots, locks, deadlock detection |
| `internal/wal` | write-ahead log, checkpoints, recovery |
| `internal/buffer` | buffer pool |
| `internal/storage` | pages, data files, control file |

The design is in [docs/DESIGN.md](docs/DESIGN.md). Choices made while building, and why, are in [docs/decisions.md](docs/decisions.md).

## Limits of version 1

One node, one user and password sent in clear text (the server listens on 127.0.0.1 unless you change `listen_address`), no TLS, no foreign keys, views, subqueries or outer joins, and rows of at most about 8 KB. Settings are in `data/thoth.conf`; any of them can be overridden with `--key=value` on `thoth start`.
