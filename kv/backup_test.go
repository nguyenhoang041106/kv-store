package kv

import (
	"errors"
	"fmt"
	"math/rand"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/nguyenhoang041106/kv-store/internal/simfs"
	"github.com/nguyenhoang041106/kv-store/internal/vfs"
)

// TestBackupAtEveryPowerCut makes a backup in the middle of a workload and cuts
// the power after every file operation. A backup that was reported as finished
// must hold exactly the state at that moment, whatever the original does
// afterwards. An unfinished one must hold it too, be empty, or refuse to open.
func TestBackupAtEveryPowerCut(t *testing.T) {
	run := func(cut int, survival simfs.Survival) (ops int, finished bool, err error) {
		rng := rand.New(rand.NewSource(5))
		fs := simfs.New()
		h := newHistory()
		if cut > 0 {
			fs.CutPowerAt(cut)
		}
		reopen := func() (*DB, error) { return Open("d", small(fs)) }
		var empty, full [2]uint64
		made := false
		db, err := reopen()
		if err == nil {
			if db, err = workload(db, reopen, rng, h, 40, false); err == nil {
				full, made = fingerprint(h.m), true
				if err = db.Backup("b"); err == nil {
					finished = true
					db, err = workload(db, reopen, rng, h, 40, false)
				}
			}
		}
		if err != nil && !errors.Is(err, simfs.ErrPowerCut) {
			return 0, finished, err
		}
		ops = fs.Ops()
		after := fs.PowerCut(survival, rng)
		if db != nil {
			db.Close()
		}
		if db, err = Open("d", small(after)); err != nil {
			return 0, finished, err
		}
		if err := h.verify(db); err != nil {
			return 0, finished, err
		}
		db.Close()
		names, err := after.List("b")
		if !made || (err != nil && !finished) {
			return ops, finished, nil
		}
		b, err := Open("b", small(after))
		if errors.Is(err, ErrCorrupt) && !finished {
			return ops, finished, nil
		}
		if err != nil {
			return 0, finished, fmt.Errorf("backup with files %v: %w", names, err)
		}
		defer b.Close()
		got, _, err := contents(b)
		if err != nil {
			return 0, finished, err
		}
		if got != full && (finished || got != empty || len(names) > 0) {
			return 0, finished, fmt.Errorf("the backup holds something else (finished %v, files %v)", finished, names)
		}
		return ops, finished, nil
	}
	for _, survival := range []simfs.Survival{simfs.LoseAll, simfs.KeepAll, simfs.KeepSome} {
		ops, _, err := run(0, survival)
		if err != nil {
			t.Fatal(err)
		}
		var done atomic.Int64
		parallel(ops, func(i int) {
			_, finished, err := run(i+1, survival)
			if err != nil {
				t.Errorf("survival %v, cut after %d: %v", survival, i+1, err)
			}
			if finished {
				done.Add(1)
			}
		})
		if n := int(done.Load()); n == 0 || n == ops {
			t.Fatalf("%d of %d runs had a finished backup; the cuts miss a part", n, ops)
		}
	}
}

// TestBackupWhileWriting checks on a real disk that a backup taken under load
// is one point in time, that both sides can be changed afterwards without
// disturbing each other, and that an existing directory is left alone.
func TestBackupWhileWriting(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(filepath.Join(dir, "db"), &Options{MemtableSize: 64 << 10, TableSize: 32 << 10, LevelSize: 128 << 10})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	// Every batch writes the same number to all keys.
	write := func(db *DB, n int) error {
		b := &Batch{}
		for k := 0; k < 20; k++ {
			b.Put(fmt.Appendf(nil, "key%02d", k), fmt.Appendf(nil, "%0100d", n))
		}
		return db.Apply(b)
	}
	var acked atomic.Int64
	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for n := 1; ; n++ {
			select {
			case <-stop:
				return
			default:
			}
			if err := write(db, n); err != nil {
				t.Error(err)
				return
			}
			acked.Store(int64(n))
		}
	}()
	number := func(db *DB) (n int64) {
		_, m, err := contents(db)
		if err != nil {
			t.Fatal(err)
		}
		first := m["key00"]
		for k, v := range m {
			if v != first {
				t.Fatalf("%s is from another batch", k)
			}
		}
		fmt.Sscanf(first, "%d", &n)
		return n
	}
	for i := 0; i < 5; i++ {
		for from := acked.Load(); acked.Load() < from+50; {
		}
		before := acked.Load()
		to := filepath.Join(dir, "backups", fmt.Sprint(i))
		if err := db.Backup(to); err != nil {
			t.Fatal(err)
		}
		after := acked.Load() + 1
		if err := Check(to); err != nil {
			t.Fatal(err)
		}
		b, err := Open(to, nil)
		if err != nil {
			t.Fatal(err)
		}
		if n := number(b); n < before || n > after {
			t.Errorf("backup holds batch %d, want %d to %d", n, before, after)
		}
		if err := write(b, 7); err != nil {
			t.Fatal(err)
		}
		if err := b.Compact(); err != nil {
			t.Fatal(err)
		}
		b.Close()
		if err := db.Backup(to); err == nil {
			t.Error("a backup overwrote a directory that was in use")
		}
	}
	close(stop)
	wg.Wait()
	if n := number(db); n != acked.Load() {
		t.Errorf("the original holds batch %d, want %d", n, acked.Load())
	}
	db.Close()
	if err := Check(filepath.Join(dir, "db")); err != nil {
		t.Fatal(err)
	}
}

// noLinks is a disk without hard links, or a target on another file system.
type noLinks struct{ vfs.FS }

func (noLinks) Link(_, _ string) error { return errors.New("not supported") }

func TestBackupWithoutHardLinks(t *testing.T) {
	sim := simfs.New()
	opt := small(sim)
	opt.fs = noLinks{sim}
	db, err := Open("d", opt)
	if err != nil {
		t.Fatal(err)
	}
	h := newHistory()
	rng := rand.New(rand.NewSource(1))
	reopen := func() (*DB, error) { return Open("d", opt) }
	if db, err = workload(db, reopen, rng, h, 60, false); err != nil {
		t.Fatal(err)
	}
	if err := db.Backup("b"); err != nil {
		t.Fatal(err)
	}
	after := sim.PowerCut(simfs.LoseAll, rng)
	db.Close()
	b, err := Open("b", small(after))
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	if got, _, err := contents(b); err != nil || got != fingerprint(h.m) {
		t.Errorf("the copy differs (%v)", err)
	}
}
