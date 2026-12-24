package storage

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"os"
	"path/filepath"
)

// ControlSize is the size of the control file.
const ControlSize = 4096

const (
	controlMagic   = 0x54484F54 // "THOT"
	FormatVersion  = 1
	ctlOffMagic    = 0
	ctlOffVersion  = 4
	ctlOffCkptLSN  = 8
	ctlOffNextTxid = 16
	ctlOffClean    = 24
	ctlOffCRC      = ControlSize - 4
)

// Control is the content of data/control.
type Control struct {
	Version       uint32
	CheckpointLSN uint64
	NextTxid      uint64
	CleanShutdown bool
}

// ControlPath returns the path of the control file in a data directory.
func ControlPath(dataDir string) string { return filepath.Join(dataDir, "control") }

// Encode serializes the control file to 4 KB with a trailing CRC32.
func (c *Control) Encode() []byte {
	b := make([]byte, ControlSize)
	binary.BigEndian.PutUint32(b[ctlOffMagic:], controlMagic)
	binary.BigEndian.PutUint32(b[ctlOffVersion:], c.Version)
	binary.BigEndian.PutUint64(b[ctlOffCkptLSN:], c.CheckpointLSN)
	binary.BigEndian.PutUint64(b[ctlOffNextTxid:], c.NextTxid)
	if c.CleanShutdown {
		b[ctlOffClean] = 1
	}
	binary.BigEndian.PutUint32(b[ctlOffCRC:], crc32.Checksum(b[:ctlOffCRC], crcTable))
	return b
}

// DecodeControl parses and checks a control file image.
func DecodeControl(b []byte) (*Control, error) {
	if len(b) != ControlSize {
		return nil, fmt.Errorf("control file: size %d, want %d", len(b), ControlSize)
	}
	if binary.BigEndian.Uint32(b[ctlOffMagic:]) != controlMagic {
		return nil, errors.New("control file: bad magic (not a Thoth data directory)")
	}
	if crc32.Checksum(b[:ctlOffCRC], crcTable) != binary.BigEndian.Uint32(b[ctlOffCRC:]) {
		return nil, errors.New("control file: checksum mismatch")
	}
	c := &Control{
		Version:       binary.BigEndian.Uint32(b[ctlOffVersion:]),
		CheckpointLSN: binary.BigEndian.Uint64(b[ctlOffCkptLSN:]),
		NextTxid:      binary.BigEndian.Uint64(b[ctlOffNextTxid:]),
		CleanShutdown: b[ctlOffClean] == 1,
	}
	if c.Version != FormatVersion {
		return nil, fmt.Errorf("control file: format version %d, this build supports %d", c.Version, FormatVersion)
	}
	return c, nil
}

// ReadControl loads data/control.
func ReadControl(dataDir string) (*Control, error) {
	b, err := os.ReadFile(ControlPath(dataDir))
	if err != nil {
		return nil, err
	}
	return DecodeControl(b)
}

// WriteControl replaces data/control atomically (temp file, fsync, rename,
// fsync directory).
func WriteControl(dataDir string, c *Control) error {
	return WriteFileAtomic(ControlPath(dataDir), c.Encode())
}

// InitDataDir creates an empty data directory layout with a fresh control
// file. It fails if the directory already holds a control file.
func InitDataDir(dataDir string) error {
	if _, err := os.Stat(ControlPath(dataDir)); err == nil {
		return fmt.Errorf("%s already contains a Thoth data directory", dataDir)
	}
	for _, sub := range []string{"", "base", "wal", "log"} {
		if err := os.MkdirAll(filepath.Join(dataDir, sub), 0o755); err != nil {
			return err
		}
	}
	c := &Control{Version: FormatVersion, CheckpointLSN: 0, NextTxid: 2, CleanShutdown: true}
	return WriteControl(dataDir, c)
}
