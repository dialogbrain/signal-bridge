package spool

import (
	"os"
	"path/filepath"
	"testing"
)

func write(t *testing.T, path string) {
	t.Helper()
	if err := os.WriteFile(path, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
}

func names(t *testing.T, path string) (names []string) {
	t.Helper()
	list, err := os.ReadDir(path)
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range list {
		names = append(names, e.Name())
	}
	return names
}

// Whatever ends the process, no file stays behind.
func TestFileHasNoName(t *testing.T) {
	path := filepath.Join(t.TempDir(), "made", "for it")
	d, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	f, err := d.File()
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if left := names(t, path); left != nil {
		t.Errorf("in the directory: %q, want nothing", left)
	}
	if _, err := f.WriteString("hello"); err != nil {
		t.Fatal(err)
	}
	got := make([]byte, 5)
	if _, err := f.ReadAt(got, 0); err != nil || string(got) != "hello" {
		t.Errorf("read %q, %v", got, err)
	}
}

func TestOwnLeftoversAreSwept(t *testing.T) {
	path := t.TempDir()
	write(t, filepath.Join(path, prefix+"123"))
	write(t, filepath.Join(path, "somebody else's"))
	if _, err := Open(path); err != nil {
		t.Fatal(err)
	}
	if left := names(t, path); len(left) != 1 || left[0] != "somebody else's" {
		t.Errorf("left: %q, want only what is not ours", left)
	}
}

func TestDirectoryThatCannotBeUsed(t *testing.T) {
	file := filepath.Join(t.TempDir(), "file")
	write(t, file)
	if _, err := Open(file); err == nil {
		t.Error("no error for a directory that is a file")
	}
}

func TestSystemDirectory(t *testing.T) {
	path := t.TempDir()
	t.Setenv("TMPDIR", path)
	d, err := Open("")
	if err != nil || d.path != path {
		t.Errorf("Open = %+v, %v, want %s", d, err, path)
	}
}
