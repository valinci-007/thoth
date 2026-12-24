package main

import (
	"bufio"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

func thoth(t *testing.T, bin, stdin string, args ...string) (string, error) {
	t.Helper()
	c := exec.Command(bin, args...)
	c.Stdin = strings.NewReader(stdin)
	out, err := c.CombinedOutput()
	return string(out), err
}

// Acceptance check for M5: the real binary, from init to stop.
func TestBinaryEndToEnd(t *testing.T) {
	dir := t.TempDir()
	bin := filepath.Join(dir, "thoth")
	if out, err := exec.Command("go", "build", "-o", bin, ".").CombinedOutput(); err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
	data := filepath.Join(dir, "data")
	if out, err := thoth(t, bin, "", "start", "--data", data); err == nil || !strings.Contains(out, "thoth init") {
		t.Fatalf("start without init: %v %s", err, out)
	}
	if out, err := thoth(t, bin, "", "init", "--data", data); err != nil {
		t.Fatalf("init: %v %s", err, out)
	}
	start := func() (*exec.Cmd, string) {
		srv := exec.Command(bin, "start", "--data", data, "--port=0", "--buffer_pool_mb=4")
		pipe, _ := srv.StdoutPipe()
		srv.Stderr = os.Stderr
		if err := srv.Start(); err != nil {
			t.Fatal(err)
		}
		line, err := bufio.NewReader(pipe).ReadString('\n')
		m := regexp.MustCompile(`ready on 127\.0\.0\.1:(\d+)`).FindStringSubmatch(line)
		if err != nil || m == nil {
			t.Fatalf("server said %q, %v", line, err)
		}
		return srv, m[1]
	}
	srv, port := start()
	if out, err := thoth(t, bin, "", "start", "--data", data, "--port", "0"); err == nil || !strings.Contains(out, "another server") {
		t.Fatalf("second server on the same data: %v %s", err, out)
	}
	out, err := thoth(t, bin, `CREATE TABLE pets (id INT, name VARCHAR(20));
INSERT INTO pets
  VALUES (1, 'rex; the dog'), (22, NULL);
\d
SELECT * FROM pets ORDER BY id;
SELECT nope FROM pets;
SELECT id FROM pets WHERE id = 1`, "shell", "--port", port)
	want := `CREATE TABLE
INSERT 2
 name
------
 pets
(1 row)
 id | name
----+--------------
  1 | rex; the dog
 22 | NULL
(2 rows)
ERROR 42703: column "nope" does not exist
 id
----
  1
(1 row)
thoth: a statement failed
`
	if err == nil || out != want {
		t.Fatalf("err %v, shell printed:\n%s\nwant:\n%s", err, out, want)
	}
	if out, err := thoth(t, bin, "", "stop", "--data", data); err != nil {
		t.Fatalf("stop: %v %s", err, out)
	}
	if err := srv.Wait(); err != nil {
		t.Fatalf("server exit: %v", err)
	}
	if out, err := thoth(t, bin, "", "stop", "--data", data); err == nil {
		t.Fatalf("second stop succeeded: %s", out)
	}
	srv, port = start()
	if out, err := thoth(t, bin, "", "shell", "--port="+port, "-c", "SELECT name FROM pets WHERE id = 1"); err != nil || !strings.Contains(out, "rex; the dog") {
		t.Fatalf("after restart: %v %s", err, out)
	}
	thoth(t, bin, "", "stop", "--data", data)
	srv.Wait()
}
