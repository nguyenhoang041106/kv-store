package kv

import (
	"errors"
	"fmt"
	"io/fs"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/nguyenhoang041106/kv-store/internal/base"
	"github.com/nguyenhoang041106/kv-store/internal/manifest"
	"github.com/nguyenhoang041106/kv-store/internal/memtable"
	"github.com/nguyenhoang041106/kv-store/internal/sstable"
	"github.com/nguyenhoang041106/kv-store/internal/vfs"
	"github.com/nguyenhoang041106/kv-store/internal/wal"
)

const lockName = "LOCK"

func newMem() *memtable.Table { return memtable.New() }

// Recovery describes what Open found in the log.
type Recovery struct {
	Logs    int           `json:"logs"`
	Batches int           `json:"batches"`
	Writes  uint64        `json:"writes"`
	Torn    int64         `json:"torn_bytes"` // unfinished bytes dropped at the end
	Clean   bool          `json:"clean"`      // the last user closed the database
	Took    time.Duration `json:"took_ns"`
}

// Open opens the database in dir, creating it if the directory is empty or does
// not exist. If the last user did not close it, Open replays the log.
//
// Open refuses to continue, with an error that wraps ErrCorrupt, if it finds
// that data that had been synced is missing or damaged. It cannot find that out
// for the last sync before a crash; see decision 6 in docs/decisions.md.
func Open(dir string, opt *Options) (*DB, error) {
	if opt == nil {
		opt = &Options{}
	}
	db := &DB{
		dir: dir, opt: opt.withDefaults(),
		snapshots: map[uint64]int{}, stop: make(chan struct{}),
	}
	db.fs = db.opt.fs
	db.cond.L = &db.mu
	db.dur.cond.L = &db.dur.mu
	db.cache = sstable.NewCache(db.opt.CacheSize)
	if err := db.fs.MkdirAll(dir); err != nil {
		return nil, fmt.Errorf("kv: %w", err)
	}
	lock, err := db.fs.Lock(filepath.Join(dir, lockName))
	if err != nil {
		return nil, fmt.Errorf("kv: %w", err)
	}
	db.lock = lock
	if err := db.recover(); err != nil {
		db.keepFiles.Store(true)
		if db.state != nil {
			db.state.unref()
		}
		if db.dur.log != nil {
			db.dur.log.Abandon()
		}
		lock.Close()
		return nil, fmt.Errorf("kv: open %s: %w", dir, err)
	}
	if db.opt.inline {
		// Many restarts in a row may have filled level 0.
		if err := db.runInline(); err != nil {
			db.Close()
			return nil, err
		}
	} else {
		db.workers.Add(2)
		go db.flushLoop()
		go db.compactLoop()
		if db.opt.Sync == SyncInterval {
			db.workers.Add(1)
			go db.syncLoop()
		}
	}
	return db, nil
}

// files are the numbered files in a directory.
type files struct {
	logs, tables []uint64 // ascending
	highest      uint64
}

func listFiles(fsys vfs.FS, dir string) (f files, err error) {
	names, err := fsys.List(dir)
	if err != nil {
		return f, err
	}
	for _, name := range names {
		stem, ext, _ := strings.Cut(name, ".")
		num, err := strconv.ParseUint(stem, 10, 64)
		if err != nil || fmt.Sprintf("%06d", num) != stem {
			continue
		}
		switch ext {
		case "wal":
			f.logs = append(f.logs, num)
		case "sst":
			f.tables = append(f.tables, num)
		default:
			continue
		}
		f.highest = max(f.highest, num)
	}
	slices.Sort(f.logs)
	slices.Sort(f.tables)
	return f, nil
}

// recover brings the database from whatever a crash left behind into a clean
// state: all data in tables, an empty log, and a manifest that says so.
//
// Nothing that was there before is changed until the new manifest is in place.
// A crash during recovery therefore just means that the next Open starts over.
func (db *DB) recover() error {
	start := time.Now()
	present, err := listFiles(db.fs, db.dir)
	if err != nil {
		return err
	}
	man, err := loadManifest(db.fs, db.dir, present)
	if err != nil {
		return err
	}
	db.man = *man
	db.nextFile.Store(max(man.NextFile, present.highest))

	var levels [numLevels][]*table
	inUse := map[uint64]bool{}
	// From here on the state owns the tables, also if opening one fails.
	defer func() {
		if db.state == nil {
			db.state = newState(&memHandle{newMem(), 0}, nil, levels)
		}
	}()
	for i, l := range man.Levels {
		for _, m := range l {
			t, err := db.openTable(m)
			if err != nil {
				return err
			}
			levels[i] = append(levels[i], t)
			inUse[m.Num] = true
		}
	}

	db.lastSeq = man.LastSeq
	mem := newMem()
	flush := func() error {
		if mem.Len() == 0 {
			return nil
		}
		ms, err := db.writeTables(mem.Iter(), 0, true, nil)
		if err != nil {
			return err
		}
		for _, m := range ms {
			t, err := db.openTable(m)
			if err != nil {
				return err
			}
			levels[0] = append(levels[0], t)
			inUse[m.Num] = true
		}
		mem = newMem()
		return nil
	}
	// Versions replaced within the log are dropped right away: there are no
	// snapshots yet, and visible is what oldestNeeded falls back to.
	db.visible.Store(base.MaxSeq)
	rec, err := replay(db.fs, db.dir, man, present.logs, func(k base.Key, v []byte) error {
		mem.Add(k, v)
		db.lastSeq = k.Seq
		return nil
	}, func() error {
		if mem.Size() >= db.opt.MemtableSize {
			return flush()
		}
		return nil
	})
	if err != nil {
		return err
	}
	if err := flush(); err != nil {
		return err
	}
	db.visible.Store(db.lastSeq)
	db.dur.written.upTo, db.dur.synced.upTo = db.lastSeq, db.lastSeq

	num := db.nextFile.Add(1)
	if db.dur.log, err = wal.Create(db.fs, db.dir, num); err != nil {
		return err
	}
	db.man.Log, db.man.LastSeq, db.man.NextFile = num, db.lastSeq, db.nextFile.Load()
	db.man.Levels = describe(levels)
	if err := manifest.Save(db.fs, db.dir, &db.man); err != nil {
		return err
	}
	db.state = newState(&memHandle{newMem(), num}, nil, levels)

	// Only now is it safe to remove what the manifest no longer mentions.
	// Failures are harmless: the next Open tries again.
	for _, n := range present.logs {
		db.fs.Remove(wal.FileName(db.dir, n))
	}
	for _, n := range present.tables {
		if !inUse[n] {
			db.fs.Remove(sstable.FileName(db.dir, n))
		}
	}
	rec.Took = time.Since(start)
	db.recovery = rec
	return nil
}

// loadManifest reads the manifest. A directory without one is a new database,
// unless there are signs that a manifest has been lost.
func loadManifest(fsys vfs.FS, dir string, present files) (*manifest.Manifest, error) {
	man, err := manifest.Load(fsys, dir)
	if errors.Is(err, fs.ErrNotExist) {
		if len(present.tables) > 0 {
			return nil, base.Corruptf("there are table files but no manifest")
		}
		for _, n := range present.logs {
			// Creating a database makes the first log just before the manifest,
			// so an empty log on its own is a creation that was interrupted.
			tail, err := wal.Read(fsys, dir, n, func([]byte) error { return nil })
			if err != nil || tail.Records > 0 {
				return nil, base.Corruptf("there are log files but no manifest")
			}
		}
		return &manifest.Manifest{}, nil
	}
	if err != nil {
		return nil, err
	}
	return man, checkLevels(man.Levels)
}

// replay feeds every write in the logs to add, in order, and calls next after
// each log. It verifies that no log and no record is missing.
func replay(fsys vfs.FS, dir string, man *manifest.Manifest, logs []uint64,
	add func(base.Key, []byte) error, next func() error) (Recovery, error) {

	var rec Recovery
	for len(logs) > 0 && logs[0] < man.Log {
		logs = logs[1:] // already in tables, only not removed yet
	}
	if man.Log > 0 && (len(logs) == 0 || logs[0] != man.Log) {
		return rec, base.Corruptf("log %06d is missing", man.Log)
	}
	seq := man.LastSeq
	open := uint64(0) // an earlier log that has no end mark
	for _, num := range logs {
		var addErr error
		tail, err := wal.Read(fsys, dir, num, func(rep []byte) error {
			if open != 0 {
				// The next log is only started once the one before it is closed.
				return base.Corruptf("log %06d has lost its end", open)
			}
			rep = append([]byte(nil), rep...)
			first, n, err := decodeBatch(rep, func(k base.Key, v []byte) {
				if addErr == nil {
					addErr = add(k, v)
				}
			})
			if err != nil {
				return err
			}
			if first != seq+1 {
				return base.Corruptf("write %d follows write %d", first, seq)
			}
			seq += uint64(n)
			rec.Batches++
			rec.Writes += uint64(n)
			return addErr
		})
		if err != nil {
			return rec, err
		}
		rec.Logs++
		rec.Torn += tail.Torn
		rec.Clean = tail.Closed
		if !tail.Closed {
			open = num
		}
		if err := next(); err != nil {
			return rec, err
		}
	}
	return rec, nil
}
