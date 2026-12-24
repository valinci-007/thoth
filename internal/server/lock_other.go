//go:build !unix

package server

import "os"

func lockFile(*os.File) error { return nil }

func terminate(p *os.Process) error { return p.Kill() }
