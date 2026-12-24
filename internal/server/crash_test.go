package server

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"thoth/client"
	"thoth/internal/errs"
	"thoth/internal/storage"
)

// The crash tests run a bank with a ledger. Every transfer changes two
// balances and adds a ledger row, so after a crash the balances must equal
// what the ledger says, whatever was cut off.
const (
	bankAccounts = 12
	bankStart    = 1000
)

const bankSchema = `CREATE TABLE acc (id INT PRIMARY KEY, bal INT);
	CREATE TABLE ledger (id INT PRIMARY KEY, src INT, dst INT, amt INT, pad VARCHAR(700));
	CREATE INDEX ledger_dst ON ledger (dst);
	CREATE INDEX ledger_pad ON ledger (pad);
	CREATE TABLE ghosts (id INT);
	CREATE INDEX ghosts_id ON ghosts (id)`

// executor is a session, in-process or over the network.
type executor interface {
	query(sql string) ([][]string, error)
}

// ledgerBook remembers what the server promised.
type ledgerBook struct {
	mu      sync.Mutex
	nextID  int
	acked   map[int]bool // COMMIT was acknowledged
	unknown map[int]bool // COMMIT was sent, but no answer came
}

func newLedgerBook() *ledgerBook {
	return &ledgerBook{acked: map[int]bool{}, unknown: map[int]bool{}}
}

func (b *ledgerBook) id() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.nextID++
	return b.nextID
}

func setupBank(q executor) error {
	if _, err := q.query(bankSchema); err != nil {
		return err
	}
	var rows []string
	for i := 0; i < bankAccounts; i++ {
		rows = append(rows, fmt.Sprintf("(%d, %d)", i, bankStart))
	}
	_, err := q.query("INSERT INTO acc VALUES " + strings.Join(rows, ", "))
	return err
}

func isConflict(err error) bool {
	c := errs.CodeOf(err)
	var ce *client.Error
	if errors.As(err, &ce) {
		c = ce.Code
	}
	return c == errs.SerializationFailure || c == errs.Deadlock || c == errs.FailedTransaction
}

// bankWorker transfers money until the server is gone.
func bankWorker(q executor, rng *rand.Rand, book *ledgerBook) {
	for {
		if rng.Intn(6) == 0 { // work that must leave no trace
			q.query("BEGIN")
			q.query(fmt.Sprintf("INSERT INTO ghosts VALUES (%d), (1), (2)", rng.Int()%1000))
			q.query("UPDATE acc SET bal = 0 WHERE id = " + strconv.Itoa(rng.Intn(bankAccounts)))
			if _, err := q.query("ROLLBACK"); err != nil {
				return
			}
			continue
		}
		id, src, dst, amt := book.id(), rng.Intn(bankAccounts), rng.Intn(bankAccounts), rng.Intn(100)
		if src > dst { // one lock order, so that deadlocks do not slow the test down
			src, dst, amt = dst, src, -amt
		}
		_, err := q.query(fmt.Sprintf(`BEGIN; UPDATE acc SET bal = bal - (%d) WHERE id = %d;
			UPDATE acc SET bal = bal + %d WHERE id = %d;
			INSERT INTO ledger VALUES (%d, %d, %d, %d, '%s')`, amt, src, amt, dst, id, src, dst, amt, strings.Repeat("p", rng.Intn(700))))
		if err != nil {
			if !isConflict(err) {
				return
			}
			if _, err := q.query("ROLLBACK"); err != nil {
				return
			}
			continue
		}
		_, err = q.query("COMMIT")
		book.mu.Lock()
		if err == nil {
			book.acked[id] = true
		} else {
			book.unknown[id] = true
		}
		book.mu.Unlock()
		if err != nil {
			return
		}
	}
}

// checkBank compares the database with the book.
func checkBank(q executor, book *ledgerBook) error {
	want := make([]int, bankAccounts)
	for i := range want {
		want[i] = bankStart
	}
	rows, err := q.query("SELECT id, src, dst, amt FROM ledger")
	if err != nil {
		return err
	}
	num := func(s string) int { n, _ := strconv.Atoi(s); return n }
	found, perDst := map[int]bool{}, make([]int, bankAccounts)
	for _, r := range rows {
		id := num(r[0])
		if found[id] {
			return fmt.Errorf("ledger row %d appears twice", id)
		}
		found[id] = true
		if !book.acked[id] && !book.unknown[id] {
			return fmt.Errorf("ledger row %d is visible but was never committed", id)
		}
		want[num(r[1])] -= num(r[3])
		want[num(r[2])] += num(r[3])
		perDst[num(r[2])]++
	}
	for d, n := range perDst { // the same rows through an index
		rows, err := q.query(fmt.Sprintf("SELECT id FROM ledger WHERE dst = %d", d))
		if err != nil {
			return err
		}
		if len(rows) != n {
			return fmt.Errorf("the index finds %d ledger rows for account %d, the table has %d", len(rows), d, n)
		}
	}
	for id := range book.acked {
		if !found[id] {
			return fmt.Errorf("committed ledger row %d is lost", id)
		}
	}
	// What an unanswered COMMIT did is settled from here on.
	for id := range book.unknown {
		if found[id] {
			book.acked[id] = true
		}
	}
	book.unknown = map[int]bool{}

	if rows, err = q.query("SELECT id, bal FROM acc"); err != nil {
		return err
	}
	if len(rows) != bankAccounts {
		return fmt.Errorf("%d accounts, want %d", len(rows), bankAccounts)
	}
	for _, r := range rows {
		if id := num(r[0]); num(r[1]) != want[id] {
			return fmt.Errorf("account %d holds %s, its ledger says %d", id, r[1], want[id])
		}
	}
	if rows, err = q.query("SELECT id FROM ghosts"); err != nil {
		return err
	}
	if len(rows) != 0 {
		return fmt.Errorf("%d uncommitted rows are visible", len(rows))
	}
	return nil
}

type netExec struct{ c *client.Conn }

func (n netExec) query(sql string) ([][]string, error) {
	rs, err := n.c.Query(sql)
	if err != nil || len(rs) == 0 {
		return nil, err
	}
	var out [][]string
	for _, r := range rs[len(rs)-1].Rows {
		var f []string
		for _, v := range r {
			f = append(f, v.String())
		}
		out = append(out, f)
	}
	return out, nil
}

const crashChildEnv = "THOTH_CRASH_CHILD"

// TestMain doubles as the server process that the crash test kills.
func TestMain(m *testing.M) {
	if dir := os.Getenv(crashChildEnv); dir != "" {
		cfg := crashConfig()
		if err := Run(dir, cfg, func(addr string) { fmt.Println(addr) }, withCheckpointEvery(15*time.Millisecond)); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		os.Exit(0)
	}
	os.Exit(m.Run())
}

func crashConfig() (cfg configT) {
	cfg = testConfig()
	cfg.Port = 0
	cfg.BufferPoolMB = 1 // 128 pages, so uncommitted changes get written out
	cfg.CheckpointWALMB = 1
	cfg.MaxConnections = 16
	return cfg
}

// startChild starts a server process and returns its address, or "" if it
// was killed before it was ready.
func startChild(t *testing.T, dir string, killAfter time.Duration) (*exec.Cmd, string) {
	t.Helper()
	cmd := exec.Command(os.Args[0])
	cmd.Env = append(os.Environ(), crashChildEnv+"="+dir)
	out, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	var stderr strings.Builder
	cmd.Stderr = &stderr
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	if killAfter > 0 {
		time.AfterFunc(killAfter, func() { cmd.Process.Signal(syscall.SIGKILL) })
	}
	line, err := bufio.NewReader(out).ReadString('\n')
	if err != nil {
		cmd.Wait()
		if killAfter > 0 {
			return cmd, ""
		}
		log, _ := os.ReadFile(filepath.Join(dir, "log", "thoth.log"))
		t.Fatalf("server did not start: %v\n%s\n%s", err, stderr.String(), tail(string(log), 2000))
	}
	go io.Copy(io.Discard, out)
	return cmd, strings.TrimSpace(line)
}

func tail(s string, n int) string { return s[max(0, len(s)-n):] }

// Acceptance check for M7: kill -9 at random moments of a write workload,
// then verify. THOTH_CRASHES sets the number of crashes (1000 for the full
// check); they are split over parallel databases.
func TestKillDashNine(t *testing.T) {
	total := 40
	if s := os.Getenv("THOTH_CRASHES"); s != "" {
		total, _ = strconv.Atoi(s)
	} else if testing.Short() {
		total = 8
	}
	const lanes = 4
	for lane := 0; lane < lanes; lane++ {
		t.Run(fmt.Sprintf("db%d", lane), func(t *testing.T) {
			t.Parallel()
			killLane(t, int64(lane), total/lanes)
		})
	}
}

func killLane(t *testing.T, seed int64, crashes int) {
	rng := rand.New(rand.NewSource(seed + 100))
	dir := filepath.Join(t.TempDir(), "data")
	if err := InitDatabase(dir); err != nil {
		t.Fatal(err)
	}
	book := newLedgerBook()
	connect := func(addr string) (*client.Conn, error) { return client.Dial(addr, "thoth", "thoth") }

	commits, early := 0, 0
	for i := 0; i <= crashes; i++ {
		if i > 1 && rng.Intn(10) == 0 { // crash during recovery as well
			cmd, addr := startChild(t, dir, time.Duration(1+rng.Intn(40))*time.Millisecond)
			if addr != "" {
				cmd.Wait()
			}
			early++
		}
		cmd, addr := startChild(t, dir, 0)
		c, err := connect(addr)
		if err != nil {
			t.Fatal(err)
		}
		if i == 0 {
			err = setupBank(netExec{c})
		} else {
			err = checkBank(netExec{c}, book)
		}
		if err != nil {
			t.Fatalf("after crash %d: %v", i, err)
		}
		if len(book.acked) > 3000 { // start a fresh page now and then, to keep the checks quick
			commits += len(book.acked)
			reset := fmt.Sprintf("BEGIN; DELETE FROM ledger; UPDATE acc SET bal = %d; COMMIT", bankStart)
			if _, err := (netExec{c}).query(reset); err != nil {
				t.Fatal(err)
			}
			book.acked = map[int]bool{}
		}
		c.Close()
		if i == crashes {
			cmd.Process.Signal(syscall.SIGTERM)
			if err := cmd.Wait(); err != nil {
				t.Fatalf("clean shutdown at the end: %v", err)
			}
			break
		}
		var wg sync.WaitGroup
		for w := 0; w < 4; w++ {
			c, err := connect(addr)
			if err != nil {
				t.Fatal(err)
			}
			wg.Add(1)
			go func() {
				defer wg.Done()
				bankWorker(netExec{c}, rand.New(rand.NewSource(seed<<32+int64(i*10+w))), book)
			}()
		}
		time.Sleep(time.Duration(5+rng.Intn(100)) * time.Millisecond)
		cmd.Process.Signal(syscall.SIGKILL)
		cmd.Wait()
		wg.Wait()
	}
	t.Logf("%d crashes (%d more during startup), %d commits checked", crashes, early, commits+len(book.acked))
}

// powerSwitch simulates power loss: when it goes off, everything written
// since the last fsync may be lost, kept or torn.
type powerSwitch struct {
	dir string
	rng *rand.Rand

	mu     sync.Mutex
	off    bool
	writes int                       // cut the power after this many page writes; 0 = by time
	before map[storage.PageID][]byte // page content at the last fsync
	synced map[string]int64          // durable size of each log segment
}

var errPower = errors.New("the power is off")

func (p *powerSwitch) pagePath(id uint32) string {
	return filepath.Join(p.dir, "base", fmt.Sprintf("%d.dat", id))
}

func (p *powerSwitch) PageWrite(id storage.PageID, buf []byte) ([]byte, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.off {
		return nil, false
	}
	if _, ok := p.before[id]; !ok {
		old := make([]byte, storage.PageSize)
		if f, err := os.Open(p.pagePath(id.File)); err == nil {
			f.ReadAt(old, int64(id.Page)*storage.PageSize)
			f.Close()
		}
		p.before[id] = old
	}
	if p.writes > 0 {
		if p.writes--; p.writes == 0 {
			p.off = true // this write is the last one, and it may tear
		}
	}
	return buf, true
}

func (p *powerSwitch) FileSync(id uint32) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.off {
		return errPower
	}
	for k := range p.before {
		if k.File == id {
			delete(p.before, k)
		}
	}
	return nil
}

func (p *powerSwitch) WALWrite(path string, off int64, b []byte) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.off {
		return errPower
	}
	if _, ok := p.synced[path]; !ok {
		p.synced[path] = off
	}
	return nil
}

func (p *powerSwitch) WALSync(path string) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.off {
		return errPower
	}
	if st, err := os.Stat(path); err == nil {
		p.synced[path] = st.Size()
	}
	return nil
}

func (p *powerSwitch) cut() {
	p.mu.Lock()
	p.off = true
	p.mu.Unlock()
}

// damage rewrites the files the way a power cut could have left them.
func (p *powerSwitch) damage(t *testing.T) (torn int) {
	for id, old := range p.before {
		f, err := os.OpenFile(p.pagePath(id.File), os.O_RDWR, 0)
		if err != nil {
			continue // dropped
		}
		at := int64(id.Page) * storage.PageSize
		switch p.rng.Intn(3) {
		case 0: // never reached the disk
			f.WriteAt(old, at)
		case 1: // some sectors did
			for s := 0; s < storage.PageSize; s += 512 {
				if p.rng.Intn(2) == 0 {
					f.WriteAt(old[s:s+512], at+int64(s))
				}
			}
			torn++
		}
		f.Close()
	}
	for path, size := range p.synced {
		st, err := os.Stat(path)
		if err != nil || st.Size() <= size {
			continue
		}
		tail := st.Size() - size
		if p.rng.Intn(2) == 0 { // garbage inside the part that was not forced
			f, _ := os.OpenFile(path, os.O_RDWR, 0)
			junk := make([]byte, 1+p.rng.Intn(600))
			p.rng.Read(junk)
			f.WriteAt(junk, size+p.rng.Int63n(tail))
			f.Close()
		}
		if err := os.Truncate(path, size+p.rng.Int63n(tail+1)); err != nil {
			t.Fatal(err)
		}
	}
	return torn
}

type engineExec struct {
	e *Engine
	s *Session
}

func (x engineExec) query(sql string) ([][]string, error) {
	rs, err := x.e.Execute(x.s, sql)
	if err != nil || len(rs) == 0 {
		return nil, err
	}
	var out [][]string
	for _, r := range rs[len(rs)-1].Rows {
		var f []string
		for _, v := range r {
			f = append(f, v.String())
		}
		out = append(out, f)
	}
	return out, nil
}

// Power loss is harsher than kill -9: writes that were never forced to disk
// disappear or tear.
func TestPowerLoss(t *testing.T) {
	rounds := 60
	if s := os.Getenv("THOTH_CRASHES"); s != "" {
		rounds, _ = strconv.Atoi(s)
	} else if testing.Short() {
		rounds = 10
	}
	for lane := 0; lane < 4; lane++ {
		t.Run(fmt.Sprintf("db%d", lane), func(t *testing.T) {
			t.Parallel()
			powerLane(t, int64(lane), rounds/4)
		})
	}
}

func powerLane(t *testing.T, seed int64, rounds int) {
	rng := rand.New(rand.NewSource(seed + 500))
	dir := filepath.Join(t.TempDir(), "data")
	if err := InitDatabase(dir); err != nil {
		t.Fatal(err)
	}
	book := newLedgerBook()
	torn := 0
	for i := 0; i <= rounds; i++ {
		ps := &powerSwitch{dir: dir, rng: rng, before: map[storage.PageID][]byte{}, synced: map[string]int64{}}
		if i > 1 && rng.Intn(6) == 0 { // lose power during recovery as well
			time.AfterFunc(time.Duration(rng.Intn(15))*time.Millisecond, ps.cut)
			if e, err := OpenEngine(dir, crashConfig(), withFaults(ps), withCheckpointEvery(8*time.Millisecond)); err == nil {
				ps.cut()
				e.stopBackground()
				e.release()
			}
			ps.cut()
			torn += ps.damage(t)
			ps = &powerSwitch{dir: dir, rng: rng, before: map[storage.PageID][]byte{}, synced: map[string]int64{}}
		}
		e, err := OpenEngine(dir, crashConfig(), withFaults(ps), withCheckpointEvery(8*time.Millisecond))
		if err != nil {
			t.Fatalf("round %d: %v", i, err)
		}
		x := engineExec{e, e.NewSession()}
		if i == 0 {
			err = setupBank(x)
		} else {
			err = checkBank(x, book)
			if err == nil {
				err = checkIndexes(e)
			}
		}
		if err != nil {
			t.Fatalf("round %d: %v", i, err)
		}
		if i == rounds {
			if err := e.Close(); err != nil {
				t.Fatal(err)
			}
			break
		}
		var wg sync.WaitGroup
		for w := 0; w < 4; w++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				bankWorker(engineExec{e, e.NewSession()}, rand.New(rand.NewSource(seed<<32+int64(i*10+w))), book)
			}()
		}
		time.Sleep(time.Duration(5+rng.Intn(50)) * time.Millisecond)
		if rng.Intn(3) > 0 { // in the middle of a checkpoint
			ps.mu.Lock()
			ps.writes = 1 + rng.Intn(12)
			ps.mu.Unlock()
			time.Sleep(20 * time.Millisecond)
		}
		ps.cut()
		wg.Wait()
		e.stopBackground()
		e.release()
		torn += ps.damage(t)
	}
	t.Logf("%d power cuts, %d torn pages, %d commits checked", rounds, torn, len(book.acked))
}
