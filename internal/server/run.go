package server

import (
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"path/filepath"
	"runtime/debug"
	"strconv"
	"strings"
	"syscall"
	"time"

	"thoth/internal/config"
	"thoth/internal/storage"
)

func stack() string { return string(debug.Stack()) }

// PIDFile is the process id file in the data directory. The running server
// holds a lock on it.
const PIDFile = "thoth.pid"

// shutdownWait is how long busy sessions get to finish at shutdown.
const shutdownWait = 30 * time.Second

func openLog(dir string, level string) (*slog.Logger, io.Closer, error) {
	var l slog.Level
	if err := l.UnmarshalText([]byte(level)); err != nil {
		return nil, nil, fmt.Errorf("config: log_level must be DEBUG, INFO, WARN or ERROR, got %q", level)
	}
	if err := os.MkdirAll(filepath.Join(dir, "log"), 0o755); err != nil {
		return nil, nil, err
	}
	f, err := os.OpenFile(filepath.Join(dir, "log", "thoth.log"), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		return nil, nil, err
	}
	return slog.New(slog.NewTextHandler(f, &slog.HandlerOptions{Level: l})), f, nil
}

func acquirePID(dir string) (*os.File, error) {
	f, err := os.OpenFile(filepath.Join(dir, PIDFile), os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		return nil, err
	}
	if err := lockFile(f); err != nil {
		f.Close()
		return nil, fmt.Errorf("another server is running on %s", dir)
	}
	if err := f.Truncate(0); err != nil {
		f.Close()
		return nil, err
	}
	_, err = f.WriteAt([]byte(strconv.Itoa(os.Getpid())+"\n"), 0)
	return f, err
}

// Run is thoth start: it opens the data directory, serves until SIGTERM or
// SIGINT and shuts down cleanly. ready is called with the bound address.
func Run(dir string, cfg config.Config, ready func(addr string), opts ...Option) error {
	if _, err := os.Stat(storage.ControlPath(dir)); errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("%s is not a Thoth data directory; create one with: thoth init --data %s", dir, dir)
	}
	log, logFile, err := openLog(dir, cfg.LogLevel)
	if err != nil {
		return err
	}
	defer logFile.Close()
	pid, err := acquirePID(dir)
	if err != nil {
		return err
	}
	defer func() {
		os.Remove(pid.Name())
		pid.Close()
	}()
	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGTERM, os.Interrupt)

	log.Info("starting", "version", Version, "data", dir, "pid", os.Getpid())
	e, err := OpenEngine(dir, cfg, append(opts, WithLogger(log))...)
	if err != nil {
		log.Error("startup failed", "err", err)
		return err
	}
	srv, err := Listen(e, log)
	if err != nil {
		e.Close()
		return err
	}
	log.Info("listening", "addr", srv.Addr())
	go srv.Serve()
	ready(srv.Addr())

	s := <-sig
	log.Info("shutting down", "signal", s.String())
	srv.Shutdown(shutdownWait)
	if err := e.Close(); err != nil {
		log.Error("shutdown failed", "err", err)
		return err
	}
	log.Info("stopped")
	return nil
}

// Stop is thoth stop: it signals the running server and waits for it to end.
func Stop(dir string) error {
	path := filepath.Join(dir, PIDFile)
	b, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("no server is running on %s", dir)
	}
	if err != nil {
		return err
	}
	n, err := strconv.Atoi(strings.TrimSpace(string(b)))
	if err != nil {
		return fmt.Errorf("%s does not hold a process id", path)
	}
	if !running(path) {
		os.Remove(path)
		return fmt.Errorf("no server is running on %s (removed a stale PID file)", dir)
	}
	p, err := os.FindProcess(n)
	if err != nil {
		return err
	}
	if err := terminate(p); err != nil {
		return err
	}
	for end := time.Now().Add(shutdownWait + time.Minute); time.Now().Before(end); time.Sleep(20 * time.Millisecond) {
		if !running(path) {
			return nil
		}
	}
	return fmt.Errorf("the server (pid %d) is still shutting down", n)
}

// running reports whether a server holds the PID file's lock.
func running(path string) bool {
	f, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		return false
	}
	defer f.Close()
	return lockFile(f) != nil
}
