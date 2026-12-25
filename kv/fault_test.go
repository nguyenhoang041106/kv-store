package kv

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nguyenhoang041106/kv-store/internal/vfs"
)

// Faults on the real file system with real threads. The tests on the simulated
// disk run flushes and compactions in one thread and so cannot show mistakes
// that need two things to happen at the same time.

// hookFS calls write before every write and sync before every sync of a log.
type hookFS struct {
	vfs.FS
	write, sync func(n int) error
}

type hookFile struct {
	vfs.File
	fs *hookFS
}

func (h *hookFS) Create(name string) (vfs.File, error) {
	f, err := h.FS.Create(name)
	if err != nil || filepath.Ext(name) != ".wal" {
		return f, err
	}
	return &hookFile{f, h}, nil
}

func (f *hookFile) Write(p []byte) (int, error) {
	if f.fs.write != nil {
		if err := f.fs.write(len(p)); err != nil {
			return 0, err
		}
	}
	return f.File.Write(p)
}

func (f *hookFile) Sync() error {
	if f.fs.sync != nil {
		if err := f.fs.sync(0); err != nil {
			return err
		}
	}
	return f.File.Sync()
}

var errFull = errors.New("no space left on device")

// A backup must hold everything acknowledged before it, also if something else
// has just started to write the memory table to a file.
func TestBackupDuringCompact(t *testing.T) {
	for round := 0; round < 20; round++ {
		dir := t.TempDir()
		db, err := Open(filepath.Join(dir, "db"), &Options{Sync: SyncNever})
		must(t, err)
		for i := 0; i < 2000; i++ {
			must(t, db.Put(fmt.Appendf(nil, "k%05d", i), make([]byte, 500)))
		}
		must(t, db.Put([]byte("acknowledged"), nil))
		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			if err := db.Compact(); err != nil {
				t.Error(err)
			}
		}()
		go func() {
			defer wg.Done()
			time.Sleep(time.Duration(round%10) * 500 * time.Microsecond)
			if err := db.Backup(filepath.Join(dir, "copy")); err != nil {
				t.Error(err)
			}
		}()
		wg.Wait()
		must(t, db.Close())
		db, err = Open(filepath.Join(dir, "copy"), nil)
		must(t, err)
		_, ok, err := db.Get([]byte("acknowledged"))
		must(t, err)
		if !ok {
			t.Fatalf("round %d: the backup lacks a write that was acknowledged before it", round)
		}
		must(t, db.Close())
	}
}

// A sync that waits behind a failed write must not report success.
func TestSyncBehindAFailedWrite(t *testing.T) {
	var armed atomic.Bool
	reached, goOn := make(chan struct{}), make(chan struct{})
	fs := &hookFS{FS: vfs.OS, write: func(int) error {
		if !armed.CompareAndSwap(true, false) {
			return nil
		}
		close(reached)
		<-goOn
		return errFull
	}}
	db, err := Open(t.TempDir(), &Options{Sync: SyncNever, fs: fs})
	must(t, err)
	armed.Store(true)
	put, synced := make(chan error, 1), make(chan error, 1)
	go func() { put <- db.Put([]byte("x"), nil) }()
	<-reached
	go func() { synced <- db.Sync() }()
	time.Sleep(20 * time.Millisecond) // Sync now waits for the file
	close(goOn)
	if err := <-put; !errors.Is(err, ErrReadOnly) {
		t.Errorf("Put: %v", err)
	}
	if err := <-synced; !errors.Is(err, ErrReadOnly) {
		t.Errorf("Sync: %v", err)
	}
	if _, ok, _ := db.Get([]byte("x")); ok {
		t.Error("the lost write is visible")
	}
	db.Close()
}

// The disk is full while many clients write and syncs run in the background.
func TestFullDiskWithBackgroundSync(t *testing.T) {
	for round := 0; round < 200; round++ {
		dir := t.TempDir()
		var left atomic.Int64
		left.Store(4000 + int64(round)*13)
		fs := &hookFS{FS: vfs.OS, write: func(n int) error {
			if left.Add(-int64(n)) < 0 {
				return errFull
			}
			return nil
		}}
		db, err := Open(dir, &Options{Sync: SyncInterval, SyncEvery: 50 * time.Microsecond, fs: fs})
		must(t, err)
		var wg sync.WaitGroup
		var acknowledged [16]int
		for w := range acknowledged {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for i := 1; db.Put(fmt.Appendf(nil, "%d", w), fmt.Appendf(nil, "%d", i)) == nil; i++ {
					acknowledged[w] = i
				}
			}()
		}
		wg.Wait()
		db.Close()
		db, err = Open(dir, nil)
		must(t, err)
		for w, want := range acknowledged {
			v, _, err := db.Get(fmt.Appendf(nil, "%d", w))
			must(t, err)
			got := 0
			fmt.Sscan(string(v), &got)
			if got < want {
				t.Fatalf("round %d: client %d had write %d acknowledged, after reopening there is %d", round, w, want, got)
			}
		}
		must(t, db.Close())
	}
}

// A flush that ends just before the compaction task goes to sleep must not be
// missed: with level 0 full, nothing else would ever wake it.
func TestCompactionIsNotMissed(t *testing.T) {
	db, err := Open(t.TempDir(), &Options{
		Sync: SyncNever, MemtableSize: 64 << 10, L0Compact: 2, L0Stall: 2,
		beforeIdle: func() { time.Sleep(5 * time.Millisecond) },
	})
	must(t, err)
	done := make(chan error, 1)
	go func() {
		for i := 0; i < 2000; i++ {
			if err := db.Put(fmt.Appendf(nil, "%d", i), make([]byte, 1000)); err != nil {
				done <- err
				return
			}
		}
		done <- nil
	}()
	select {
	case err := <-done:
		must(t, err)
		must(t, db.Close())
	case <-time.After(20 * time.Second):
		t.Fatal("writers wait for a compaction that nobody starts")
	}
}

// An update that fails waits until what it has read is safe. Others must be
// able to write in the meantime.
func TestFailedUpdateDoesNotHoldUpWriters(t *testing.T) {
	var armed atomic.Bool
	goOn := make(chan struct{})
	fs := &hookFS{FS: vfs.OS, sync: func(int) error {
		if armed.Load() {
			<-goOn
		}
		return nil
	}}
	db, err := Open(t.TempDir(), &Options{fs: fs})
	must(t, err)
	armed.Store(true)
	put := func(key string) error {
		var b Batch
		b.Put([]byte(key), nil)
		_, err := db.ApplyAsync(&b)
		return err
	}
	must(t, put("a"))
	errNo := errors.New("no")
	failed, wrote := make(chan error, 1), make(chan error, 1)
	inside := make(chan struct{})
	go func() {
		failed <- db.Update(func(tx *Tx) error { close(inside); return errNo })
	}()
	<-inside
	go func() { wrote <- put("b") }()
	select {
	case err := <-wrote:
		must(t, err)
	case <-time.After(5 * time.Second):
		t.Error("a write waits for the sync of a failed update")
	}
	armed.Store(false)
	close(goOn)
	if err := <-failed; err != errNo {
		t.Error(err)
	}
	must(t, db.Close())
}

func TestCheckOfNoDatabase(t *testing.T) {
	dir := t.TempDir()
	if err := Check(dir); err == nil {
		t.Error("an empty directory passes as a database")
	}
	if err := Check(filepath.Join(dir, "none")); err == nil {
		t.Error("a missing directory passes as a database")
	}
	must(t, os.WriteFile(filepath.Join(dir, "letter.txt"), nil, 0o644))
	if err := Check(dir); err == nil {
		t.Error("a directory with other files passes as a database")
	}
	if names, _ := os.ReadDir(dir); len(names) != 1 {
		t.Errorf("Check has left %v", names)
	}
}
