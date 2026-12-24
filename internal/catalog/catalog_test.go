package catalog

import (
	"testing"

	"thoth/internal/access"
	"thoth/internal/buffer"
	"thoth/internal/errs"
	"thoth/internal/storage"
	"thoth/internal/txn"
)

func TestCatalogSurvivesReopen(t *testing.T) {
	d, err := storage.OpenDiskManager(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	pool := buffer.New(d, 64)
	if err := Bootstrap(pool); err != nil {
		t.Fatal(err)
	}
	m := txn.NewManager(2, txn.NewStatusTable())
	tx := m.Begin()
	c, err := Open(pool, tx, nil)
	if err != nil {
		t.Fatal(err)
	}
	cols := []access.Column{{Name: "id", Type: access.TypeInt}, {Name: "s", Type: access.TypeVarchar, Len: 9, Nullable: true}}
	a, err := c.CreateTable(tx, "a", cols)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.CreateTable(tx, "a", cols); errs.CodeOf(err) != errs.DuplicateTable {
		t.Fatalf("err = %v", err)
	}
	if _, err := c.CreateTable(tx, "b", cols); err != nil {
		t.Fatal(err)
	}
	other := m.Begin()
	if _, err := c.Table(other, "a"); errs.CodeOf(err) != errs.UndefinedTable {
		t.Fatalf("uncommitted table is visible to others: %v", err)
	}
	m.Commit(tx)
	if _, err := c.Table(other, "a"); err != nil {
		t.Fatal(err)
	}
	if err := c.DropTable(other, a); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Table(other, "a"); errs.CodeOf(err) != errs.UndefinedTable {
		t.Fatalf("err = %v", err)
	}
	m.Commit(other)

	c2, err := Open(pool, m.Begin(), nil)
	if err != nil {
		t.Fatal(err)
	}
	ts := c2.Tables(m.Begin())
	if len(ts) != 1 || ts[0].Name != "b" || len(ts[0].Cols) != 2 || ts[0].Cols[1] != cols[1] {
		t.Fatalf("reopened catalog: %+v", ts)
	}
	if c2.seq[seqTable] != FirstUserID+2 {
		t.Fatalf("sequence = %d", c2.seq[seqTable])
	}
}
