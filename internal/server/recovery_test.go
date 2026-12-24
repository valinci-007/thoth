package server

import (
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"thoth/internal/storage"
	"thoth/internal/wal"
)

// The log is cut after every single record of a workload full of B+tree
// splits. Whatever remains, recovery must give well-formed indexes and exactly
// the rows whose COMMIT is in the log.
func TestLogCutAfterEveryRecord(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "data")
	if err := InitDatabase(dir); err != nil {
		t.Fatal(err)
	}
	e := openTest(t, dir)
	s := e.NewSession()
	mustExec(t, e, s, "CREATE TABLE t (k VARCHAR(3000) PRIMARY KEY, n INT)")
	if err := e.Close(); err != nil {
		t.Fatal(err)
	}
	// From here on only the log changes: the pool is large enough and no
	// checkpoint runs.
	e = openTest(t, dir)
	ctl, err := storage.ReadControl(dir)
	if err != nil {
		t.Fatal(err)
	}
	s = e.NewSession()
	rng := rand.New(rand.NewSource(21))
	const rows = 60
	for i := 0; i < rows; i++ {
		mustExec(t, e, s, fmt.Sprintf("INSERT INTO t VALUES ('%s', %d)", strings.Repeat(string(rune('a'+rng.Intn(26))), 1500+rng.Intn(1500))+fmt.Sprint(i), i))
	}
	e.stopBackground()
	e.release()

	r, err := wal.NewReader(dir, ctl.CheckpointLSN)
	if err != nil {
		t.Fatal(err)
	}
	type cut struct {
		at        wal.LSN
		committed int
	}
	var cuts []cut
	commits, groups := 0, 0
	for {
		rec, ok, err := r.Next()
		if err != nil {
			t.Fatal(err)
		}
		if !ok {
			break
		}
		if rec.Type == wal.Commit {
			commits++
		}
		if rec.More && rec.Type == wal.FullPageImage {
			groups++
		}
		cuts = append(cuts, cut{r.Pos(), commits})
	}
	if commits != rows || groups < 50 {
		t.Fatalf("the workload has %d commits and %d grouped images", commits, groups)
	}
	if testing.Short() {
		cuts = cuts[len(cuts)*4/5:]
	}
	for _, c := range cuts {
		work := filepath.Join(t.TempDir(), "copy")
		if err := os.CopyFS(work, os.DirFS(dir)); err != nil {
			t.Fatal(err)
		}
		logs, _ := filepath.Glob(filepath.Join(work, "wal", "*.log"))
		if len(logs) != 1 {
			t.Fatalf("%d log segments", len(logs))
		}
		var first wal.LSN
		fmt.Sscanf(filepath.Base(logs[0]), "%d.log", &first)
		if err := os.Truncate(logs[0], int64(c.at-first)); err != nil {
			t.Fatal(err)
		}
		e := openTest(t, work)
		if err := checkIndexes(e); err != nil {
			t.Fatalf("log cut at %d: %v", c.at, err)
		}
		if got := len(mustExec(t, e, e.NewSession(), "SELECT n FROM t WHERE k >= ''").Rows); got != c.committed {
			t.Fatalf("log cut at %d: %d rows, %d were committed", c.at, got, c.committed)
		}
		e.release()
		e.stopBackground()
		os.RemoveAll(work)
	}
	t.Logf("%d cuts", len(cuts))
}

func TestDamagedControlFileIsRefused(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "data")
	if err := InitDatabase(dir); err != nil {
		t.Fatal(err)
	}
	b, _ := os.ReadFile(storage.ControlPath(dir))
	b[100] ^= 1
	os.WriteFile(storage.ControlPath(dir), b, 0o644)
	if _, err := OpenEngine(dir, testConfig()); err == nil {
		t.Fatal("opened a data directory with a damaged control file")
	}
}

// A checkpoint lets the segments before it go, and dropped tables lose their
// files at the next start.
func TestSegmentsAndFilesAreCleanedUp(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "data")
	if err := InitDatabase(dir); err != nil {
		t.Fatal(err)
	}
	e := openTest(t, dir)
	s := e.NewSession()
	mustExec(t, e, s, "CREATE TABLE big (id INT PRIMARY KEY, g INT, s VARCHAR(20))")
	loadRows(t, e, s, "big", 200_000)
	segments := func() int {
		m, _ := filepath.Glob(filepath.Join(dir, "wal", "*.log"))
		return len(m)
	}
	if n := segments(); n < 2 {
		t.Fatalf("%d segments after loading", n)
	}
	if err := e.ckpt.Run(false); err != nil {
		t.Fatal(err)
	}
	if n := segments(); n != 1 {
		t.Fatalf("%d segments after a checkpoint", n)
	}
	mustExec(t, e, s, "DROP TABLE big; BEGIN; CREATE TABLE gone (a INT PRIMARY KEY)")
	if err := e.Close(); err != nil {
		t.Fatal(err)
	}
	e = openTest(t, dir)
	defer e.Close()
	if ids := e.disk.FileIDs(); len(ids) != 4 {
		t.Fatalf("data files left: %v", ids)
	}
}
