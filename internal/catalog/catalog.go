// Package catalog keeps the table, column and index definitions. They live in
// ordinary system tables and are cached in memory.
package catalog

import (
	"fmt"
	"sort"
	"strings"
	"sync"

	"thoth/internal/access"
	"thoth/internal/buffer"
	"thoth/internal/errs"
	"thoth/internal/storage"
	"thoth/internal/txn"
)

// System table ids, which are also their file ids.
const (
	SysTablesID    = 1
	SysColumnsID   = 2
	SysIndexesID   = 3
	SysSequencesID = 4

	// FirstUserID is where table, index and file ids of user objects start.
	FirstUserID = 16
)

// TableInfo describes a table. It is immutable once published: DDL replaces
// the whole struct.
type TableInfo struct {
	ID      uint32
	Name    string
	Cols    []access.Column
	Heap    *access.Heap
	Indexes []*IndexInfo
	System  bool

	// Rows produces the content of a system view, which has no heap.
	Rows func() [][]access.Value
}

// ColumnInfo is a column definition.
type ColumnInfo = access.Column

// IndexInfo describes a single-column B+tree index.
type IndexInfo struct {
	ID      uint32
	TableID uint32
	Name    string
	Col     int
	Unique  bool
	FileID  uint32
	Root    uint32
	Tree    *access.BTree
}

// Column finds a column by name, or returns -1.
func (t *TableInfo) Column(name string) int {
	for i := range t.Cols {
		if t.Cols[i].Name == name {
			return i
		}
	}
	return -1
}

func col(name string, typ access.Type) access.Column { return access.Column{Name: name, Type: typ} }

func varchar(name string, n int) access.Column {
	return access.Column{Name: name, Type: access.TypeVarchar, Len: n}
}

// MaxName is the longest table, column or index name, in bytes.
const MaxName = 128

const (
	tInt  = access.TypeInt
	tBool = access.TypeBool
)

var sysDefs = []struct {
	id   uint32
	name string
	cols []access.Column
}{
	{SysTablesID, "sys_tables", []access.Column{col("table_id", tInt), varchar("name", MaxName), col("heap_file_id", tInt), col("created_txn", tInt)}},
	{SysColumnsID, "sys_columns", []access.Column{col("table_id", tInt), col("ordinal", tInt), varchar("name", MaxName), varchar("type", 16), col("length", tInt), col("nullable", tBool), col("is_primary_key", tBool)}},
	{SysIndexesID, "sys_indexes", []access.Column{col("index_id", tInt), col("table_id", tInt), varchar("name", MaxName+8), col("column_ordinal", tInt), col("is_unique", tBool), col("index_file_id", tInt), col("root_page_id", tInt)}},
	{SysSequencesID, "sys_sequences", []access.Column{varchar("name", 32), col("next_value", tInt)}},
}

// Sequence names in sys_sequences.
const (
	seqTable = "table_id"
	seqIndex = "index_id"
	seqFile  = "file_id"
)

// view is a set of name → definition maps. A nil entry in a transaction's
// private view means "dropped".
type view struct{ tables map[string]*TableInfo }

// Catalog is the in-memory cache over the system tables. DDL writes the
// system tables first; other transactions see the change once it commits.
// Callers of the methods that change it hold txn.DDLLock, so at most one
// transaction has uncommitted DDL.
type Catalog struct {
	pool   *buffer.Pool
	onDead func()

	mu      sync.RWMutex
	tables  map[string]*TableInfo
	private map[uint64]*view // uncommitted DDL by transaction id
	seq     map[string]uint32
	sys     map[uint32]*TableInfo

	// Dropped files wait here until vacuum removes them.
	dropped []DroppedFiles
}

// DroppedFiles are the files of a table or index dropped by a transaction.
type DroppedFiles struct {
	Txid  uint64
	Files []uint32
}

// Bootstrap creates the system tables in a new data directory.
func Bootstrap(pool *buffer.Pool) error {
	t := &txn.Txn{ID: txn.BootstrapID}
	c := &Catalog{pool: pool}
	c.reset()
	for _, d := range sysDefs {
		if _, err := access.CreateHeap(pool, t, d.id, d.id); err != nil {
			return err
		}
	}
	c.openSystem()
	for _, d := range sysDefs {
		if err := c.writeTable(t, c.sys[d.id], d.id); err != nil {
			return err
		}
	}
	for _, s := range []string{seqTable, seqIndex, seqFile} {
		if err := c.sysInsert(t, SysSequencesID, access.Varchar(s), access.Int(FirstUserID)); err != nil {
			return err
		}
	}
	return nil
}

func (c *Catalog) reset() {
	c.tables = map[string]*TableInfo{}
	c.private = map[uint64]*view{}
	c.seq = map[string]uint32{}
	c.sys = map[uint32]*TableInfo{}
}

func (c *Catalog) openSystem() {
	for _, d := range sysDefs {
		ti := &TableInfo{ID: d.id, Name: d.name, Cols: d.cols, Heap: c.openHeap(d.id), System: true}
		c.sys[d.id] = ti
		c.tables[d.name] = ti
	}
}

// Open loads the catalog into memory, reading as transaction t.
// onDead (may be nil) is called whenever a table has come to need a vacuum.
func Open(pool *buffer.Pool, t *txn.Txn, onDead func()) (*Catalog, error) {
	c := &Catalog{pool: pool, onDead: onDead}
	c.reset()
	c.openSystem()
	byID := map[uint32]*TableInfo{}
	err := c.sysScan(t, SysTablesID, func(_ storage.RecordID, r []access.Value) error {
		if id := uint32(r[0].I); id >= FirstUserID {
			byID[id] = &TableInfo{ID: id, Name: r[1].S, Heap: c.openHeap(uint32(r[2].I))}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	type colRow struct {
		ord int64
		c   access.Column
	}
	cols := map[uint32][]colRow{}
	err = c.sysScan(t, SysColumnsID, func(_ storage.RecordID, r []access.Value) error {
		typ, ok := typeByName[r[3].S]
		if !ok {
			return errs.New(errs.Corruption, "catalog: unknown column type %q", r[3].S)
		}
		id := uint32(r[0].I)
		cols[id] = append(cols[id], colRow{r[1].I, access.Column{Name: r[2].S, Type: typ, Len: int(r[4].I), Nullable: r[5].IsTrue(), PrimaryKey: r[6].IsTrue()}})
		return nil
	})
	if err != nil {
		return nil, err
	}
	for id, ti := range byID {
		cs := cols[id]
		sort.Slice(cs, func(i, j int) bool { return cs[i].ord < cs[j].ord })
		for _, x := range cs {
			ti.Cols = append(ti.Cols, x.c)
		}
		c.tables[ti.Name] = ti
	}
	err = c.sysScan(t, SysIndexesID, func(_ storage.RecordID, r []access.Value) error {
		ti := byID[uint32(r[1].I)]
		if ti == nil {
			return errs.New(errs.Corruption, "catalog: index %q has no table", r[2].S)
		}
		ix := &IndexInfo{ID: uint32(r[0].I), TableID: ti.ID, Name: r[2].S, Col: int(r[3].I), Unique: r[4].IsTrue(), FileID: uint32(r[5].I), Root: uint32(r[6].I)}
		if ix.Col < 0 || ix.Col >= len(ti.Cols) {
			return errs.New(errs.Corruption, "catalog: index %q is on column %d of %q", ix.Name, ix.Col, ti.Name)
		}
		ix.Tree = access.OpenBTree(pool, ix.FileID, ix.Root, ti.Heap.FileID, &ti.Cols[ix.Col])
		ti.Indexes = append(ti.Indexes, ix)
		return nil
	})
	if err != nil {
		return nil, err
	}
	for _, ti := range byID {
		sort.Slice(ti.Indexes, func(i, j int) bool { return ti.Indexes[i].ID < ti.Indexes[j].ID })
	}
	err = c.sysScan(t, SysSequencesID, func(_ storage.RecordID, r []access.Value) error {
		c.seq[r[0].S] = uint32(r[1].I)
		return nil
	})
	return c, err
}

var typeByName = map[string]access.Type{
	"INT": access.TypeInt, "DOUBLE": access.TypeDouble, "BOOLEAN": access.TypeBool,
	"VARCHAR": access.TypeVarchar, "TIMESTAMP": access.TypeTimestamp,
}

// AddView registers a system view: a read-only table computed on demand.
func (c *Catalog) AddView(name string, cols []access.Column, rows func() [][]access.Value) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.tables[name] = &TableInfo{Name: name, Cols: cols, System: true, Rows: rows}
}

// Table finds a table visible to t.
func (c *Catalog) Table(t *txn.Txn, name string) (*TableInfo, error) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	if ti := c.find(t, name); ti != nil {
		return ti, nil
	}
	return nil, errs.New(errs.UndefinedTable, "table %q does not exist", name)
}

func (c *Catalog) find(t *txn.Txn, name string) *TableInfo {
	if v := c.private[t.ID]; v != nil {
		if ti, ok := v.tables[name]; ok {
			return ti
		}
	}
	return c.tables[name]
}

// Tables lists the user tables visible to t in id order.
func (c *Catalog) Tables(t *txn.Txn) []*TableInfo {
	c.mu.RLock()
	defer c.mu.RUnlock()
	names := map[string]bool{}
	for n := range c.tables {
		names[n] = true
	}
	if v := c.private[t.ID]; v != nil {
		for n := range v.tables {
			names[n] = true
		}
	}
	var out []*TableInfo
	for n := range names {
		if ti := c.find(t, n); ti != nil && !ti.System {
			out = append(out, ti)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out
}

// Index finds an index visible to t and the table it belongs to.
func (c *Catalog) Index(t *txn.Txn, name string) (*TableInfo, *IndexInfo, error) {
	for _, ti := range c.Tables(t) {
		for _, ix := range ti.Indexes {
			if ix.Name == name {
				return ti, ix, nil
			}
		}
	}
	return nil, nil, errs.New(errs.UndefinedObject, "index %q does not exist", name)
}

// publish makes a definition visible to t now and to everyone at commit. A
// nil ti drops the name.
func (c *Catalog) publish(t *txn.Txn, name string, ti *TableInfo) {
	c.mu.Lock()
	defer c.mu.Unlock()
	v := c.private[t.ID]
	if v == nil {
		v = &view{tables: map[string]*TableInfo{}}
		c.private[t.ID] = v
		t.OnCommit(func() {
			c.mu.Lock()
			defer c.mu.Unlock()
			for n, ti := range v.tables {
				if ti == nil {
					delete(c.tables, n)
				} else {
					c.tables[n] = ti
				}
			}
			delete(c.private, t.ID)
		})
		t.OnAbort(func() {
			c.mu.Lock()
			defer c.mu.Unlock()
			delete(c.private, t.ID)
		})
	}
	v.tables[name] = ti
}

func (c *Catalog) openHeap(file uint32) *access.Heap {
	h := access.OpenHeap(c.pool, file)
	h.OnDead = c.onDead
	return h
}

// Files returns every file the committed catalog refers to.
func (c *Catalog) Files() map[uint32]bool {
	c.mu.RLock()
	defer c.mu.RUnlock()
	out := map[uint32]bool{}
	for _, ti := range c.tables {
		if ti.Heap != nil {
			out[ti.Heap.FileID] = true
		}
		for _, ix := range ti.Indexes {
			out[ix.FileID] = true
		}
	}
	return out
}

func checkName(kind, name string) error {
	if len(name) > MaxName {
		return errs.New(errs.ProgramLimit, "%s name is longer than %d bytes", kind, MaxName)
	}
	return nil
}

// CreateTable adds a table with an empty heap.
func (c *Catalog) CreateTable(t *txn.Txn, name string, cols []access.Column) (*TableInfo, error) {
	if err := checkName("table", name); err != nil {
		return nil, err
	}
	c.mu.RLock()
	exists := c.find(t, name) != nil
	c.mu.RUnlock()
	if strings.HasPrefix(name, "sys_") {
		return nil, errs.New(errs.InsufficientRights, "table names that start with sys_ are reserved")
	}
	if exists {
		return nil, errs.New(errs.DuplicateTable, "table %q already exists", name)
	}
	seen := map[string]bool{}
	for _, col := range cols {
		if err := checkName("column", col.Name); err != nil {
			return nil, err
		}
		if seen[col.Name] {
			return nil, errs.New(errs.DuplicateColumn, "column %q appears twice", col.Name)
		}
		seen[col.Name] = true
	}
	id, err := c.nextID(t, seqTable)
	if err != nil {
		return nil, err
	}
	fileID, err := c.nextID(t, seqFile)
	if err != nil {
		return nil, err
	}
	c.dropOnAbort(t, fileID)
	h, err := access.CreateHeap(c.pool, t, fileID, id)
	if err != nil {
		return nil, err
	}
	h.OnDead = c.onDead
	ti := &TableInfo{ID: id, Name: name, Cols: cols, Heap: h}
	if err := c.writeTable(t, ti, fileID); err != nil {
		return nil, err
	}
	c.publish(t, name, ti)
	for i, col := range cols {
		if col.PrimaryKey {
			return c.CreateIndex(t, ti, name+"_pkey", i, true)
		}
	}
	return ti, nil
}

// CreateIndex adds an index to a table and fills it. The caller holds the
// table lock exclusively. It returns the table's new definition.
func (c *Catalog) CreateIndex(t *txn.Txn, ti *TableInfo, name string, col int, unique bool) (*TableInfo, error) {
	if ti.System {
		return nil, errs.New(errs.InsufficientRights, "%q is a system table", ti.Name)
	}
	if len(name) > MaxName+8 {
		return nil, errs.New(errs.ProgramLimit, "index name is longer than %d bytes", MaxName+8)
	}
	if _, _, err := c.Index(t, name); err == nil {
		return nil, errs.New(errs.DuplicateTable, "index %q already exists", name)
	}
	id, err := c.nextID(t, seqIndex)
	if err != nil {
		return nil, err
	}
	fileID, err := c.nextID(t, seqFile)
	if err != nil {
		return nil, err
	}
	c.dropOnAbort(t, fileID)
	ix := &IndexInfo{ID: id, TableID: ti.ID, Name: name, Col: col, Unique: unique, FileID: fileID, Root: access.RootPage}
	if ix.Tree, err = access.CreateBTree(c.pool, t, fileID, id, ti.Heap.FileID, &ti.Cols[col]); err != nil {
		return nil, err
	}
	dup, err := access.BuildIndex(t, ti.Heap, ti.Cols, col, ix.Tree, unique)
	if err != nil {
		return nil, err
	}
	if dup != nil {
		return nil, errs.New(errs.UniqueViolation, "cannot create unique index %q: %s appears more than once in %q", name, dup, ti.Cols[col].Name)
	}
	if err := c.sysInsert(t, SysIndexesID, access.Int(int64(id)), access.Int(int64(ti.ID)), access.Varchar(name), access.Int(int64(col)),
		access.Bool(unique), access.Int(int64(fileID)), access.Int(int64(ix.Root))); err != nil {
		return nil, err
	}
	changed := *ti
	changed.Indexes = append(ti.Indexes[:len(ti.Indexes):len(ti.Indexes)], ix)
	c.publish(t, ti.Name, &changed)
	return &changed, nil
}

// DropIndex removes an index. The caller holds the table lock exclusively.
func (c *Catalog) DropIndex(t *txn.Txn, ti *TableInfo, ix *IndexInfo) error {
	if ti.Cols[ix.Col].PrimaryKey && ix.Name == ti.Name+"_pkey" {
		return errs.New(errs.NotSupported, "index %q enforces the PRIMARY KEY of %q", ix.Name, ti.Name)
	}
	if err := c.sysDelete(t, SysIndexesID, func(r []access.Value) bool { return r[0].I == int64(ix.ID) }); err != nil {
		return err
	}
	changed := *ti
	changed.Indexes = nil
	for _, x := range ti.Indexes {
		if x.ID != ix.ID {
			changed.Indexes = append(changed.Indexes, x)
		}
	}
	c.publish(t, ti.Name, &changed)
	t.OnCommit(func() { c.queueDrop(t.ID, ix.FileID) })
	return nil
}

// dropOnAbort queues a file for removal if t does not commit.
func (c *Catalog) dropOnAbort(t *txn.Txn, fileID uint32) {
	t.OnAbort(func() { c.queueDrop(t.ID, fileID) })
}

func (c *Catalog) queueDrop(txid uint64, files ...uint32) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.dropped = append(c.dropped, DroppedFiles{Txid: txid, Files: files})
}

// TakeDropped hands over the files of drops that committed (and creates that
// aborted) before the horizon. The caller deletes them.
func (c *Catalog) TakeDropped(horizon uint64) []uint32 {
	c.mu.Lock()
	defer c.mu.Unlock()
	var files []uint32
	var keep []DroppedFiles
	for _, d := range c.dropped {
		if d.Txid < horizon {
			files = append(files, d.Files...)
		} else {
			keep = append(keep, d)
		}
	}
	c.dropped = keep
	return files
}

// SystemTables lists the stored system tables.
func (c *Catalog) SystemTables() []*TableInfo {
	var out []*TableInfo
	for _, d := range sysDefs {
		out = append(out, c.sys[d.id])
	}
	return out
}

func (c *Catalog) writeTable(t *txn.Txn, ti *TableInfo, fileID uint32) error {
	if err := c.sysInsert(t, SysTablesID, access.Int(int64(ti.ID)), access.Varchar(ti.Name), access.Int(int64(fileID)), access.Int(int64(t.ID))); err != nil {
		return err
	}
	for i, col := range ti.Cols {
		if err := c.sysInsert(t, SysColumnsID, access.Int(int64(ti.ID)), access.Int(int64(i)), access.Varchar(col.Name),
			access.Varchar(col.Type.String()), access.Int(int64(col.Len)), access.Bool(col.Nullable), access.Bool(col.PrimaryKey)); err != nil {
			return err
		}
	}
	return nil
}

// DropTable removes a table and its indexes from the catalog. Its files go
// once the drop is committed and no snapshot can need them.
func (c *Catalog) DropTable(t *txn.Txn, ti *TableInfo) error {
	if ti.System {
		return errs.New(errs.InsufficientRights, "%q is a system table", ti.Name)
	}
	id := int64(ti.ID)
	for _, d := range []struct {
		table uint32
		col   int
	}{{SysTablesID, 0}, {SysColumnsID, 0}, {SysIndexesID, 1}} {
		if err := c.sysDelete(t, d.table, func(r []access.Value) bool { return r[d.col].I == id }); err != nil {
			return err
		}
	}
	files := []uint32{ti.Heap.FileID}
	for _, ix := range ti.Indexes {
		files = append(files, ix.FileID)
	}
	c.publish(t, ti.Name, nil)
	t.OnCommit(func() { c.queueDrop(t.ID, files...) })
	return nil
}

// nextID takes the next value of a sequence and stores it as part of t. The
// in-memory counter never goes back, so ids are not reused after an abort.
func (c *Catalog) nextID(t *txn.Txn, name string) (uint32, error) {
	c.mu.Lock()
	id := c.seq[name]
	c.seq[name] = id + 1
	c.mu.Unlock()
	if err := c.sysDelete(t, SysSequencesID, func(r []access.Value) bool { return r[0].S == name }); err != nil {
		return 0, err
	}
	return id, c.sysInsert(t, SysSequencesID, access.Varchar(name), access.Int(int64(id)+1))
}

func (c *Catalog) sysInsert(t *txn.Txn, table uint32, vals ...access.Value) error {
	ti := c.sys[table]
	tup, err := access.EncodeTuple(ti.Cols, vals)
	if err != nil {
		return fmt.Errorf("catalog: %w", err)
	}
	_, err = ti.Heap.Insert(t, tup)
	return err
}

func (c *Catalog) sysScan(t *txn.Txn, table uint32, f func(rid storage.RecordID, row []access.Value) error) error {
	ti := c.sys[table]
	it := ti.Heap.ScanAt(t, t.Latest())
	row := make([]access.Value, len(ti.Cols))
	for {
		rid, tup, ok, err := it.Next()
		if err != nil || !ok {
			return err
		}
		if err := access.DecodeTuple(ti.Cols, tup, row); err != nil {
			return err
		}
		if err := f(rid, row); err != nil {
			return err
		}
	}
}

func (c *Catalog) sysDelete(t *txn.Txn, table uint32, match func([]access.Value) bool) error {
	var rids []storage.RecordID
	if err := c.sysScan(t, table, func(rid storage.RecordID, r []access.Value) error {
		if match(r) {
			rids = append(rids, rid)
		}
		return nil
	}); err != nil {
		return err
	}
	for _, rid := range rids {
		if err := c.sys[table].Heap.MarkDeleted(t, rid); err != nil {
			return err
		}
	}
	return nil
}
