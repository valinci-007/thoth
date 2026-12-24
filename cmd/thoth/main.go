// Command thoth is the single Thoth binary: init, start, stop and shell.
package main

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"thoth/internal/config"
	"thoth/internal/server"
)

func usage() {
	fmt.Fprintln(os.Stderr, `usage:
  thoth init  --data ./data
  thoth start --data ./data [--key=value ...]
  thoth stop  --data ./data
  thoth shell [--host 127.0.0.1] [--port 5433] [--user thoth] [--password thoth] [-c "SQL"]`)
	os.Exit(2)
}

func main() {
	if len(os.Args) < 2 {
		usage()
	}
	var err error
	switch os.Args[1] {
	case "init":
		err = cmdInit(os.Args[2:])
	case "start":
		err = cmdStart(os.Args[2:])
	case "stop":
		dir, _ := dataFlag(os.Args[2:])
		if err = server.Stop(dir); err == nil {
			fmt.Println("Thoth has stopped")
		}
	case "shell":
		err = cmdShell(os.Args[2:])
	default:
		usage()
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "thoth:", err)
		os.Exit(1)
	}
}

// dataFlag extracts --data DIR or --data=DIR (default ./data).
func dataFlag(args []string) (string, []string) {
	dir := "./data"
	var rest []string
	for i := 0; i < len(args); i++ {
		a := args[i]
		switch {
		case a == "--data" && i+1 < len(args):
			dir = args[i+1]
			i++
		case len(a) > 7 && a[:7] == "--data=":
			dir = a[7:]
		default:
			rest = append(rest, a)
		}
	}
	return dir, rest
}

func cmdInit(args []string) error {
	dir, _ := dataFlag(args)
	if err := server.InitDatabase(dir); err != nil {
		return err
	}
	cfg := config.Default()
	if err := os.WriteFile(filepath.Join(dir, config.FileName), []byte(cfg.String()), 0o644); err != nil {
		return err
	}
	fmt.Printf("initialized Thoth data directory in %s\n", dir)
	return nil
}

func cmdStart(args []string) error {
	dir, rest := dataFlag(args)
	cfg, err := config.Load(dir)
	if err != nil {
		return err
	}
	if rest, err = cfg.ApplyFlags(joinPairs(rest)); err != nil {
		return err
	}
	if len(rest) > 0 {
		return fmt.Errorf("start: unexpected argument %q", rest[0])
	}
	return server.Run(dir, cfg, func(addr string) {
		fmt.Printf("Thoth is ready on %s (data in %s). Stop it with Ctrl-C or: thoth stop --data %s\n", addr, dir, dir)
	})
}

// joinPairs turns "--key value" into "--key=value".
func joinPairs(args []string) []string {
	var out []string
	for i := 0; i < len(args); i++ {
		a := args[i]
		if strings.HasPrefix(a, "--") && !strings.Contains(a, "=") && i+1 < len(args) {
			a += "=" + args[i+1]
			i++
		}
		out = append(out, a)
	}
	return out
}
