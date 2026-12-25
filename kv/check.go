package kv

import (
	"fmt"
	"slices"
	"strings"

	"github.com/nguyenhoang041106/kv-store/internal/base"
	"github.com/nguyenhoang041106/kv-store/internal/manifest"
	"github.com/nguyenhoang041106/kv-store/internal/sstable"
	"github.com/nguyenhoang041106/kv-store/internal/vfs"
)

// Check reads every byte of the database in dir and verifies checksums, key
// order and the structure of the levels. It changes nothing. The database must
// not be open.
func Check(dir string) error {
	names, err := vfs.OS.List(dir)
	if err != nil {
		return err
	}
	if !slices.ContainsFunc(names, func(n string) bool {
		return n == manifest.Name || strings.HasSuffix(n, ".sst") || strings.HasSuffix(n, ".wal")
	}) {
		return fmt.Errorf("there is no database in %s", dir)
	}
	lock, err := vfs.OS.Lock(dir + "/" + lockName)
	if err != nil {
		return err
	}
	defer lock.Close()
	return check(vfs.OS, dir)
}

func check(fsys vfs.FS, dir string) error {
	present, err := listFiles(fsys, dir)
	if err != nil {
		return err
	}
	man, err := loadManifest(fsys, dir, present)
	if err != nil {
		return err
	}
	for i, l := range man.Levels {
		for _, m := range l {
			if err := checkTable(fsys, dir, m, man.LastSeq); err != nil {
				return fmt.Errorf("level %d: %w", i, err)
			}
		}
	}
	_, err = replay(fsys, dir, man, present.logs,
		func(base.Key, []byte) error { return nil }, func() error { return nil })
	return err
}

func checkTable(fsys vfs.FS, dir string, m manifest.Table, last uint64) error {
	f, err := fsys.Open(sstable.FileName(dir, m.Num))
	if err != nil {
		return err
	}
	defer f.Close()
	r, err := sstable.Open(f, m.Num, nil)
	if err != nil {
		return err
	}
	if err := r.Check(); err != nil {
		return err
	}
	it := r.Iter(false)
	n, old := 0, 0
	var largest string
	for it.First(); it.Valid(); it.Next() {
		k := it.Key()
		if n == 0 && string(k.User) != string(m.Smallest) {
			return base.Corruptf("%06d.sst starts at %q, the manifest says %q", m.Num, k.User, m.Smallest)
		}
		if k.Seq > last {
			return base.Corruptf("%06d.sst holds write %d, the manifest ends at %d", m.Num, k.Seq, last)
		}
		if n > 0 && string(k.User) == largest {
			old++
		}
		largest = string(k.User)
		n++
	}
	if n != m.Entries || old != m.Old || largest != string(m.Largest) {
		return base.Corruptf("%06d.sst does not match the manifest", m.Num)
	}
	return it.Err()
}
