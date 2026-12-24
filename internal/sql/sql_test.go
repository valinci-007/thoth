package sql

import (
	"fmt"
	"reflect"
	"strings"
	"testing"

	"thoth/internal/errs"
)

// show renders an expression with explicit parentheses.
func show(e Expr) string {
	switch e := e.(type) {
	case *Literal:
		return e.Value.String()
	case *ColumnRef:
		if e.Table != "" {
			return e.Table + "." + e.Name
		}
		return e.Name
	case *Unary:
		return "(" + e.Op + " " + show(e.X) + ")"
	case *Binary:
		return "(" + show(e.L) + " " + e.Op + " " + show(e.R) + ")"
	case *IsNull:
		if e.Not {
			return "(" + show(e.X) + " IS NOT NULL)"
		}
		return "(" + show(e.X) + " IS NULL)"
	case *FuncCall:
		if e.Star {
			return e.Name + "(*)"
		}
		var a []string
		for _, x := range e.Args {
			a = append(a, show(x))
		}
		return e.Name + "(" + strings.Join(a, ", ") + ")"
	}
	return "?"
}

func TestExpressionPrecedence(t *testing.T) {
	for in, want := range map[string]string{
		"a OR b AND c":                 "(a OR (b AND c))",
		"NOT a = 1 AND b":              "((NOT (a = 1)) AND b)",
		"1 + 2 * 3 - 4":                "((1 + (2 * 3)) - 4)",
		"-a * -2":                      "((- a) * -2)",
		"a < b + 1 OR c IS NOT NULL":   "((a < (b + 1)) OR (c IS NOT NULL))",
		"(a OR b) AND NOT NOT c":       "((a OR b) AND (NOT (NOT c)))",
		"t.x != 'it''s'":               "(t.x <> 'it''s')",
		"8 / 4 / 2":                    "((8 / 4) / 2)",
		"-9223372036854775808":         "-9223372036854775808",
		"count(*) + sum(a * 2)":        "(count(*) + sum((a * 2)))",
		`"Select" = "a""b"`:            `(Select = a"b)`,
		"1.5e3 + .5":                   "(1500 + 0.5)",
		"TIMESTAMP '2026-01-02' > ts":  "(TIMESTAMP '2026-01-02 00:00:00' > ts)",
		"timestamp = 1 -- a comment\n": "(timestamp = 1)",
		"(a = b) = c":                  "((a = b) = c)",
	} {
		ps, err := Parse("SELECT " + in)
		if err != nil {
			t.Errorf("%s: %v", in, err)
			continue
		}
		if got := show(ps[0].Stmt.(*SelectStmt).Items[0].Expr); got != want {
			t.Errorf("%s: got %s want %s", in, got, want)
		}
	}
}

func TestStatements(t *testing.T) {
	ps, err := Parse(`CREATE TABLE T (id INT PRIMARY KEY, "Name" VARCHAR(20) NOT NULL, d DOUBLE PRECISION);
		;; SELECT x.a AS b, y.*, c z FROM t x JOIN u AS y ON x.id = y.id INNER JOIN v ON true WHERE a > 1
		   GROUP BY a, b ORDER BY a DESC, b ASC, c LIMIT 10;
		INSERT INTO t (a, b) VALUES (1, 'x;y'), (2, NULL); update t set a = a + 1, b = 2 where c;
		DELETE FROM t; DROP TABLE t; CREATE UNIQUE INDEX i ON t (a); DROP INDEX i;
		BEGIN TRANSACTION; COMMIT WORK; ROLLBACK; EXPLAIN SELECT 1; VACUUM; VACUUM t`)
	if err != nil {
		t.Fatal(err)
	}
	var kinds []string
	for _, p := range ps {
		kinds = append(kinds, strings.TrimSuffix(strings.TrimPrefix(fmt.Sprintf("%T", p.Stmt), "*sql."), "Stmt"))
	}
	want := "CreateTable Select Insert Update Delete DropTable CreateIndex DropIndex Begin Commit Rollback Explain Vacuum Vacuum"
	if got := strings.Join(kinds, " "); got != want {
		t.Fatalf("got  %s\nwant %s", got, want)
	}
	ct := ps[0].Stmt.(*CreateTableStmt)
	if ct.Name != "t" || ct.Columns[1].Name != "Name" || ct.Columns[1].Nullable || !ct.Columns[0].PrimaryKey || ct.Columns[0].Nullable || !ct.Columns[2].Nullable {
		t.Fatalf("CREATE TABLE parsed as %+v", ct)
	}
	sel := ps[1].Stmt.(*SelectStmt)
	if len(sel.From.Joins) != 2 || sel.Items[1].StarTable != "y" || sel.Items[2].Alias != "z" || !sel.OrderBy[0].Desc || sel.OrderBy[1].Desc || *sel.Limit != 10 {
		t.Fatalf("SELECT parsed as %+v", sel)
	}
	if ps[2].Text != "INSERT INTO t (a, b) VALUES (1, 'x;y'), (2, NULL)" {
		t.Fatalf("text = %q", ps[2].Text)
	}
}

func TestSyntaxErrors(t *testing.T) {
	for in, pos := range map[string]string{
		"SELEC 1":                         "line 1, column 1",
		"SELECT 1 +":                      "line 1, column 11",
		"SELECT\n  * FROM":                "line 2, column 9",
		"SELECT 'abc":                     "line 1, column 8",
		"SELECT 1 LIMIT x":                "line 1, column 16",
		"CREATE TABLE t (a FOO)":          "line 1, column 19",
		"CREATE TABLE t (a VARCHAR(0))":   "line 1, column 27",
		"SELECT a FROM t WHERE a < b < c": "line 1, column 29",
		"SELECT 12abc":                    "line 1, column 8",
		"SELECT #":                        "line 1, column 8",
		"INSERT INTO t VALUES (1":         "line 1, column 24",
		"SELECT 1 2":                      "line 1, column 10",
		"EXPLAIN DROP TABLE t":            "line 1, column 9",
	} {
		_, err := Parse(in)
		if errs.CodeOf(err) != errs.Syntax || !strings.HasSuffix(err.Error(), pos) {
			t.Errorf("%q: err = %v, want 42601 at %s", in, err, pos)
		}
	}
	if _, err := Parse("SELECT " + strings.Repeat("(", 100000)); errs.CodeOf(err) != errs.ProgramLimit {
		t.Errorf("deep nesting: %v", err)
	}
	if _, err := Parse("SELECT 9223372036854775808"); errs.CodeOf(err) != errs.NumericOutOfRange {
		t.Errorf("big integer: %v", err)
	}
}

func TestSplit(t *testing.T) {
	stmts, rest := Split("SELECT 1; SELECT ';' -- no; split\n, 2;\n INSERT")
	if !reflect.DeepEqual(stmts, []string{"SELECT 1", "SELECT ';' -- no; split\n, 2"}) || strings.TrimSpace(rest) != "INSERT" {
		t.Fatalf("got %q rest %q", stmts, rest)
	}
	if stmts, rest = Split("SELECT 'open; "); len(stmts) != 0 || rest == "" {
		t.Fatalf("got %q rest %q", stmts, rest)
	}
	if stmts, rest = Split("SELECT #; SELECT 2; -- done"); len(stmts) != 2 || rest != "" {
		t.Fatalf("got %q rest %q", stmts, rest)
	}
}

func FuzzParse(f *testing.F) {
	f.Add("SELECT a, count(*) FROM t WHERE x = 1.5 AND y IS NULL GROUP BY a ORDER BY 1 LIMIT 3;")
	f.Add("INSERT INTO t VALUES ('a''b', -1, TIMESTAMP '2020-01-01')")
	f.Add("CREATE TABLE t (a INT PRIMARY KEY, b VARCHAR(10))")
	f.Fuzz(func(t *testing.T, s string) {
		_, _ = Parse(s)
		Split(s)
	})
}
