// Package config reads data/thoth.conf (key = value lines) and applies
// --key=value overrides from the command line.
package config

import (
	"bufio"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
)

// Config holds every server setting.
type Config struct {
	Port              int
	ListenAddress     string
	MaxConnections    int
	BufferPoolMB      int
	WALBufferMB       int
	CheckpointSeconds int
	CheckpointWALMB   int
	SortMemMB         int
	User              string
	Password          string
	LogLevel          string
}

// Default returns the defaults from the design plan.
func Default() Config {
	return Config{
		Port:              5433,
		ListenAddress:     "127.0.0.1",
		MaxConnections:    64,
		BufferPoolMB:      128,
		WALBufferMB:       16,
		CheckpointSeconds: 300,
		CheckpointWALMB:   256,
		SortMemMB:         64,
		User:              "thoth",
		Password:          "thoth",
		LogLevel:          "INFO",
	}
}

// FileName is the config file inside the data directory.
const FileName = "thoth.conf"

// Path returns the config path in a data directory.
func Path(dataDir string) string { return filepath.Join(dataDir, FileName) }

// Set applies one key = value pair.
func (c *Config) Set(key, val string) error {
	key = strings.TrimSpace(strings.ToLower(key))
	val = strings.TrimSpace(val)
	atoi := func(dst *int) error {
		n, err := strconv.Atoi(val)
		if err != nil || n < 0 {
			return fmt.Errorf("config: %s must be a non-negative integer, got %q", key, val)
		}
		*dst = n
		return nil
	}
	switch key {
	case "port":
		return atoi(&c.Port)
	case "listen_address":
		c.ListenAddress = val
	case "max_connections":
		return atoi(&c.MaxConnections)
	case "buffer_pool_mb":
		return atoi(&c.BufferPoolMB)
	case "wal_buffer_mb":
		return atoi(&c.WALBufferMB)
	case "checkpoint_interval_s":
		return atoi(&c.CheckpointSeconds)
	case "checkpoint_wal_mb":
		return atoi(&c.CheckpointWALMB)
	case "sort_mem_mb":
		return atoi(&c.SortMemMB)
	case "user":
		c.User = val
	case "password":
		c.Password = val
	case "log_level":
		c.LogLevel = strings.ToUpper(val)
	default:
		return fmt.Errorf("config: unknown key %q", key)
	}
	return nil
}

// Load reads the config file (missing file = defaults).
func Load(dataDir string) (Config, error) {
	c := Default()
	f, err := os.Open(Path(dataDir))
	if os.IsNotExist(err) {
		return c, nil
	}
	if err != nil {
		return c, err
	}
	defer f.Close()
	sc := bufio.NewScanner(f)
	line := 0
	for sc.Scan() {
		line++
		s := strings.TrimSpace(sc.Text())
		if i := strings.IndexByte(s, '#'); i >= 0 {
			s = strings.TrimSpace(s[:i])
		}
		if s == "" {
			continue
		}
		k, v, ok := strings.Cut(s, "=")
		if !ok {
			return c, fmt.Errorf("config line %d: expected key = value", line)
		}
		if err := c.Set(k, v); err != nil {
			return c, fmt.Errorf("config line %d: %w", line, err)
		}
	}
	return c, sc.Err()
}

// ApplyFlags applies --key=value arguments and returns the rest.
func (c *Config) ApplyFlags(args []string) ([]string, error) {
	var rest []string
	for _, a := range args {
		if strings.HasPrefix(a, "--") && strings.Contains(a, "=") {
			k, v, _ := strings.Cut(strings.TrimPrefix(a, "--"), "=")
			if k == "data" {
				rest = append(rest, a)
				continue
			}
			if err := c.Set(k, v); err != nil {
				return nil, err
			}
			continue
		}
		rest = append(rest, a)
	}
	return rest, nil
}

// String renders the config as a thoth.conf file.
func (c Config) String() string {
	m := map[string]string{
		"port":                  strconv.Itoa(c.Port),
		"listen_address":        c.ListenAddress,
		"max_connections":       strconv.Itoa(c.MaxConnections),
		"buffer_pool_mb":        strconv.Itoa(c.BufferPoolMB),
		"wal_buffer_mb":         strconv.Itoa(c.WALBufferMB),
		"checkpoint_interval_s": strconv.Itoa(c.CheckpointSeconds),
		"checkpoint_wal_mb":     strconv.Itoa(c.CheckpointWALMB),
		"sort_mem_mb":           strconv.Itoa(c.SortMemMB),
		"user":                  c.User,
		"password":              c.Password,
		"log_level":             c.LogLevel,
	}
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var b strings.Builder
	b.WriteString("# Thoth configuration. Every key can be overridden with --key=value.\n")
	for _, k := range keys {
		fmt.Fprintf(&b, "%s = %s\n", k, m[k])
	}
	return b.String()
}
