// Package vfs is the small set of file operations the database needs.
//
// The engine never calls package os directly. It goes through this interface so
// that the tests can put a simulated disk underneath, one that forgets whatever
// was not synced when the power is cut.
package vfs

import (
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"sort"
)

// File is an open file. Files opened for writing only ever grow at the end.
type File interface {
	io.Writer
	io.ReaderAt
	io.Closer
	// Sync returns once the file's contents are on stable storage.
	Sync() error
	Size() (int64, error)
}

// FS is a file system.
//
// Creating, renaming or removing a name is only durable after SyncDir on the
// directory that holds it. Syncing a file does not make its name durable.
type FS interface {
	// Create makes a new empty file for writing. It fails if the name exists.
	Create(name string) (File, error)
	// Open opens an existing file for reading.
	Open(name string) (File, error)
	// Rename atomically replaces newname with oldname.
	Rename(oldname, newname string) error
	Remove(name string) error
	// Link makes newname a second name for the contents of oldname.
	Link(oldname, newname string) error
	// List returns the names in a directory, sorted.
	List(dir string) ([]string, error)
	MkdirAll(dir string) error
	// SyncDir makes earlier creates, renames and removes in dir durable.
	SyncDir(dir string) error
	// Lock takes an exclusive lock that is released when the holder closes it
	// or when the process dies.
	Lock(name string) (io.Closer, error)
}

// OS is the real file system.
var OS FS = osFS{}

type osFS struct{}

type osFile struct{ *os.File }

func (f osFile) Size() (int64, error) {
	st, err := f.Stat()
	if err != nil {
		return 0, err
	}
	return st.Size(), nil
}

func (f osFile) Sync() error { return syncFile(f.File) }

func (osFS) Create(name string) (File, error) {
	f, err := os.OpenFile(name, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o644)
	if err != nil {
		return nil, err
	}
	return osFile{f}, nil
}

func (osFS) Open(name string) (File, error) {
	f, err := os.Open(name)
	if err != nil {
		return nil, err
	}
	return osFile{f}, nil
}

func (osFS) Rename(oldname, newname string) error { return os.Rename(oldname, newname) }
func (osFS) Remove(name string) error             { return os.Remove(name) }
func (osFS) Link(oldname, newname string) error   { return os.Link(oldname, newname) }
func (osFS) SyncDir(dir string) error             { return syncDir(dir) }
func (osFS) Lock(name string) (io.Closer, error)  { return lockFile(name) }

func (osFS) List(dir string) ([]string, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	names := make([]string, 0, len(entries))
	for _, e := range entries {
		names = append(names, e.Name())
	}
	sort.Strings(names)
	return names, nil
}

// MkdirAll creates dir and any missing parents, one by one, and syncs the parent
// of each so that the new names survive a power cut.
func (fs osFS) MkdirAll(dir string) error {
	dir, err := filepath.Abs(dir)
	if err != nil {
		return err
	}
	var missing []string // deepest first
	for d := dir; ; d = filepath.Dir(d) {
		info, err := os.Stat(d)
		if err == nil && !info.IsDir() {
			return fmt.Errorf("%s is not a directory", d)
		}
		if err == nil {
			// An earlier call may have died between creating d and syncing its
			// parent. Without the right to read the parent, that was not us.
			if err := syncDir(filepath.Dir(d)); err != nil && !os.IsPermission(err) {
				return err
			}
			break
		}
		if !os.IsNotExist(err) {
			return err
		}
		missing = append(missing, d)
		if filepath.Dir(d) == d {
			break
		}
	}
	for _, d := range slices.Backward(missing) {
		if err := os.Mkdir(d, 0o755); err != nil && !os.IsExist(err) {
			return err
		}
		if err := syncDir(filepath.Dir(d)); err != nil {
			return err
		}
	}
	return nil
}

// ReadFile reads a whole file through fs.
func ReadFile(fs FS, name string) ([]byte, error) {
	f, err := fs.Open(name)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	size, err := f.Size()
	if err != nil {
		return nil, err
	}
	b := make([]byte, size)
	if size == 0 {
		return b, nil
	}
	n, err := f.ReadAt(b, 0)
	if int64(n) == size {
		return b, nil
	}
	if err == nil || err == io.EOF {
		err = io.ErrUnexpectedEOF
	}
	return nil, err
}
