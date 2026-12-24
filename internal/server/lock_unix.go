//go:build unix

package server

import (
	"os"
	"syscall"
)

// lockFile takes an exclusive lock that the system drops when the process
// ends, however it ends.
func lockFile(f *os.File) error {
	return syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB)
}

func terminate(p *os.Process) error { return p.Signal(syscall.SIGTERM) }
