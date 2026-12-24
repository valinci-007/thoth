package main

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"unicode/utf8"

	"thoth/client"
	"thoth/internal/sql"
)

const shellHelp = `Type SQL and end it with a semicolon; a statement may span lines.
  \d        list tables
  \?        this help
  \q        quit (or Ctrl-D)
`

type shell struct {
	conn        *client.Conn
	in          io.Reader
	out, errOut io.Writer
	interactive bool
	failed      bool
}

func cmdShell(args []string) error {
	host, port, user, pass, command := "127.0.0.1", "5433", "thoth", "thoth", ""
	flags := map[string]*string{"--host": &host, "--port": &port, "--user": &user, "--password": &pass, "-c": &command}
	for i := 0; i < len(args); i++ {
		k, v, eq := strings.Cut(args[i], "=")
		dst := flags[k]
		if dst == nil {
			return fmt.Errorf("shell: unknown option %q", args[i])
		}
		if !eq {
			if i++; i >= len(args) {
				return fmt.Errorf("shell: %s needs a value", k)
			}
			v = args[i]
		}
		*dst = v
	}
	conn, err := client.Dial(host+":"+port, user, pass)
	if err != nil {
		return err
	}
	defer conn.Close()
	st, _ := os.Stdin.Stat()
	sh := &shell{conn: conn, in: os.Stdin, out: os.Stdout, errOut: os.Stderr,
		interactive: st != nil && st.Mode()&os.ModeCharDevice != 0}
	if command != "" {
		sh.run(command)
	} else {
		if sh.interactive {
			fmt.Fprintf(sh.out, "%s, session %d. Type \\? for help, \\q to quit.\n", conn.ServerVer, conn.SessionID)
		}
		if err := sh.loop(); err != nil {
			return err
		}
	}
	if sh.failed && !sh.interactive {
		return errors.New("a statement failed")
	}
	return nil
}

func (sh *shell) prompt(continued bool) {
	if !sh.interactive {
		return
	}
	mark := ""
	switch sh.conn.TxState() {
	case 'T':
		mark = "*"
	case 'E':
		mark = "!"
	}
	if continued {
		fmt.Fprintf(sh.out, "    %s-> ", mark)
	} else {
		fmt.Fprintf(sh.out, "thoth%s> ", mark)
	}
}

func (sh *shell) loop() error {
	r := bufio.NewReader(sh.in)
	pending := ""
	for {
		sh.prompt(pending != "")
		line, err := r.ReadString('\n')
		if pending == "" && strings.HasPrefix(strings.TrimSpace(line), `\`) {
			switch cmd := strings.TrimSpace(line); cmd {
			case `\q`:
				return nil
			case `\d`:
				sh.run("SELECT name FROM sys_tables WHERE table_id >= 16 ORDER BY name")
			case `\?`:
				fmt.Fprint(sh.out, shellHelp)
			default:
				fmt.Fprintf(sh.errOut, "unknown command %s, try \\?\n", cmd)
			}
			line = ""
		}
		pending += line
		stmts, rest := sql.Split(pending)
		if err != nil && rest != "" { // the last statement may lack its semicolon
			stmts, rest = append(stmts, rest), ""
		}
		pending = rest
		for _, s := range stmts {
			if lost := sh.run(s); lost != nil {
				return lost
			}
		}
		if err != nil {
			if sh.interactive {
				fmt.Fprintln(sh.out)
			}
			if err == io.EOF {
				return nil
			}
			return err
		}
	}
}

// run sends SQL and prints the outcome. It returns an error only when the
// connection is gone.
func (sh *shell) run(text string) error {
	rs, err := sh.conn.Query(text)
	for _, r := range rs {
		if r.Columns != nil {
			printTable(sh.out, r)
		} else {
			fmt.Fprintln(sh.out, r.Tag)
		}
	}
	if err == nil {
		return nil
	}
	sh.failed = true
	var se *client.Error
	if errors.As(err, &se) && se.Code != "57P01" && se.Code != "08P01" {
		fmt.Fprintf(sh.errOut, "ERROR %s: %s\n", se.Code, se.Message)
		return nil
	}
	return fmt.Errorf("connection lost: %w", err)
}

func printTable(w io.Writer, r client.Result) {
	width := make([]int, len(r.Columns))
	for i, c := range r.Columns {
		width[i] = utf8.RuneCountInString(c.Name)
	}
	clean := strings.NewReplacer("\n", `\n`, "\r", `\r`, "\t", `\t`, "\x1b", `\x1b`)
	text := func(v client.Value) string { return clean.Replace(v.String()) }
	for _, row := range r.Rows {
		for i, v := range row {
			width[i] = max(width[i], utf8.RuneCountInString(text(v)))
		}
	}
	bw := bufio.NewWriter(w)
	defer bw.Flush()
	line := func(cells []string, right func(int) bool) {
		for i, s := range cells {
			if i > 0 {
				bw.WriteString(" |")
			}
			pad := strings.Repeat(" ", width[i]-utf8.RuneCountInString(s))
			if right(i) {
				bw.WriteString(" " + pad + s)
			} else if i == len(cells)-1 {
				bw.WriteString(" " + s)
			} else {
				bw.WriteString(" " + s + pad)
			}
		}
		bw.WriteByte('\n')
	}
	cells := make([]string, len(r.Columns))
	for i, c := range r.Columns {
		cells[i] = c.Name
	}
	line(cells, func(int) bool { return false })
	for i := range width {
		if i > 0 {
			bw.WriteByte('+')
		}
		bw.WriteString(strings.Repeat("-", width[i]+2))
	}
	bw.WriteByte('\n')
	for _, row := range r.Rows {
		for i, v := range row {
			cells[i] = text(v)
		}
		line(cells, func(i int) bool {
			return r.Columns[i].Type == client.TypeInt || r.Columns[i].Type == client.TypeDouble
		})
	}
	unit := "rows"
	if len(r.Rows) == 1 {
		unit = "row"
	}
	fmt.Fprintf(bw, "(%d %s)\n", len(r.Rows), unit)
}
