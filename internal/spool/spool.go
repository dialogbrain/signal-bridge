// Package spool keeps what is too large for memory in files that nobody has to remove.
package spool

import (
	"cmp"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
)

const prefix = "signal-bridge-spool-"

// Dir is where the files are.
type Dir struct{ path string }

// Open uses a directory, which is made if it is not there; "" means the system's one
// for temporary files. It fails when no file can be made in it.
func Open(path string) (*Dir, error) {
	d := &Dir{cmp.Or(path, os.TempDir())}
	if err := os.MkdirAll(d.path, 0o700); err != nil {
		return nil, fmt.Errorf("open the spool: %w", err)
	}
	if err := d.sweep(); err != nil {
		return nil, err
	}
	f, err := d.File()
	if err != nil {
		return nil, err
	}
	return d, f.Close()
}

// sweep removes the files of a process that was killed before it could take their name
// away. Another process that still works does not need the names of its files.
func (d *Dir) sweep() error {
	list, err := os.ReadDir(d.path)
	if err != nil {
		return fmt.Errorf("open the spool: %w", err)
	}
	for _, e := range list {
		if strings.HasPrefix(e.Name(), prefix) {
			_ = os.Remove(filepath.Join(d.path, e.Name())) // it may be another user's
		}
	}
	return nil
}

// File returns a new, empty file. It has no name any more, so the system frees it when
// it is closed, and also when the process ends in whatever way.
func (d *Dir) File() (*os.File, error) {
	f, err := os.CreateTemp(d.path, prefix+"*")
	if err != nil {
		return nil, fmt.Errorf("make a spool file: %w", err)
	}
	if err := os.Remove(f.Name()); err != nil && !errors.Is(err, fs.ErrNotExist) {
		_ = f.Close()
		return nil, fmt.Errorf("make a spool file: %w", err)
	}
	return f, nil
}
