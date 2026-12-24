package server

import (
	"fmt"
	"math/rand"
	"sort"
	"strings"
	"testing"
)

// Random three-table joins with groups, checked against loops in Go, with and
// without indexes, with the inner side cached and not.
func TestJoinsMatchBruteForce(t *testing.T) {
	type row [2]int // NULL is -1
	rng := rand.New(rand.NewSource(77))
	for _, mode := range []string{"plain", "indexed", "tiny memory"} {
		e := newTestEngine(t)
		if mode == "tiny memory" {
			e.cfg.SortMemMB = 0
		}
		s := e.NewSession()
		data := map[string][]row{}
		for i, n := range []int{60, 25, 40} {
			tab := string(rune('a' + i))
			mustExec(t, e, s, fmt.Sprintf("CREATE TABLE %s (x INT, y INT)", tab))
			var vals []string
			for j := 0; j < n; j++ {
				r := row{rng.Intn(12) - 1, rng.Intn(12) - 1}
				data[tab] = append(data[tab], r)
				vals = append(vals, strings.ReplaceAll(fmt.Sprintf("(%d, %d)", r[0], r[1]), "-1", "NULL"))
			}
			mustExec(t, e, s, fmt.Sprintf("INSERT INTO %s VALUES %s", tab, strings.Join(vals, ", ")))
			if mode == "indexed" {
				mustExec(t, e, s, fmt.Sprintf("CREATE INDEX %s_x ON %s (x)", tab, tab))
			}
		}
		for q := 0; q < 60; q++ {
			ops := []string{"=", "=", "<", ">="}
			op1, op2, lim := ops[rng.Intn(4)], ops[rng.Intn(4)], rng.Intn(11)
			cmp := func(l int, op string, r int) bool {
				if l < 0 || r < 0 {
					return false
				}
				switch op {
				case "=":
					return l == r
				case "<":
					return l < r
				}
				return l >= r
			}
			var want []string
			count, sum := map[int]int{}, map[int]int{}
			for _, a := range data["a"] {
				for _, b := range data["b"] {
					if !cmp(a[1], op1, b[0]) {
						continue
					}
					for _, c := range data["c"] {
						if cmp(c[0], op2, b[1]) && cmp(a[0], "<", lim) {
							want = append(want, fmt.Sprintf("%d,%d,%d", a[0], b[1], c[0]))
							count[c[0]]++
							sum[c[0]] += b[1]
						}
					}
				}
			}
			from := fmt.Sprintf("FROM a JOIN b ON a.y %s b.x JOIN c ON c.x %s b.y WHERE a.x < %d", op1, op2, lim)
			var got []string
			for _, r := range mustExec(t, e, s, "SELECT a.x, b.y, c.x "+from).Rows {
				got = append(got, r[0].String()+","+r[1].String()+","+r[2].String())
			}
			sort.Strings(want)
			sort.Strings(got)
			if strings.Join(got, " ") != strings.Join(want, " ") {
				t.Fatalf("%s: %s: %d rows, want %d", mode, from, len(got), len(want))
			}
			if mode == "tiny memory" {
				continue // no room to sort
			}
			groups := mustExec(t, e, s, "SELECT c.x, COUNT(*), SUM(b.y) "+from+" GROUP BY c.x ORDER BY c.x").Rows
			if len(groups) != len(count) {
				t.Fatalf("%s: %s: %d groups, want %d", mode, from, len(groups), len(count))
			}
			for i, g := range groups {
				if k := int(g[0].I); int(g[1].I) != count[k] || int(g[2].I) != sum[k] || i > 0 && groups[i-1][0].I >= g[0].I {
					t.Fatalf("%s: %s: group %v, want count %d sum %d", mode, from, g, count[k], sum[k])
				}
			}
		}
	}
}
