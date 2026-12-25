package kv

import (
	"fmt"

	"github.com/nguyenhoang041106/kv-store/internal/manifest"
	"github.com/nguyenhoang041106/kv-store/internal/sstable"
	"github.com/nguyenhoang041106/kv-store/internal/vfs"
)

// Backup makes a copy of the database in dir, which must be empty or not exist
// yet. Reads and writes go on meanwhile. The copy is a database of its own: it
// holds every write that was finished when Backup was called, and possibly some
// that came later, in order and without gaps.
//
// Table files never change once written, so on the same file system the copy
// shares them through hard links and takes almost no time or space. It then
// protects against mistakes, not against a broken disk: copy it elsewhere for
// that. Where hard links do not work, the files are copied.
//
// A backup that was cut short has no manifest, and Open refuses it.
func (db *DB) Backup(dir string) error {
	if err := db.backup(dir); err != nil {
		return fmt.Errorf("kv: backup: %w", err)
	}
	return nil
}

func (db *DB) backup(dir string) error {
	if err := db.fs.MkdirAll(dir); err != nil {
		return err
	}
	if names, err := db.fs.List(dir); err != nil {
		return err
	} else if len(names) > 0 {
		return fmt.Errorf("%s is not empty", dir)
	}
	if err := db.flushAll(); err != nil {
		return err
	}

	// The manifest and the state that keeps its tables alive must belong
	// together, and only change together under installMu.
	db.installMu.Lock()
	man := db.man
	s, _, err := db.acquire()
	db.installMu.Unlock()
	if err != nil {
		return err
	}
	defer s.unref()

	for _, l := range man.Levels {
		for _, t := range l {
			from, to := sstable.FileName(db.dir, t.Num), sstable.FileName(dir, t.Num)
			if db.fs.Link(from, to) == nil {
				continue
			}
			if err := copyFile(db.fs, from, to); err != nil {
				return err
			}
		}
	}
	if err := db.fs.SyncDir(dir); err != nil {
		return err
	}
	// Everything is in tables, so the copy needs no log. Its manifest comes
	// last and makes it valid.
	man.Log = 0
	return manifest.Save(db.fs, dir, &man)
}

func copyFile(fsys vfs.FS, from, to string) error {
	b, err := vfs.ReadFile(fsys, from)
	if err != nil {
		return err
	}
	f, err := fsys.Create(to)
	if err != nil {
		return err
	}
	_, err = f.Write(b)
	if err == nil {
		err = f.Sync()
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	return err
}
