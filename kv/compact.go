package kv

import (
	"bytes"
	"fmt"
	"slices"
	"time"

	"github.com/nguyenhoang041106/kv-store/internal/base"
	"github.com/nguyenhoang041106/kv-store/internal/manifest"
	"github.com/nguyenhoang041106/kv-store/internal/sstable"
	"github.com/nguyenhoang041106/kv-store/internal/wal"
)

// writeTables writes the versions that src yields to new table files, leaving
// out those that no reader can see any more. When it returns, the files are on
// stable storage, but nothing refers to them yet.
//
// limit is the size at which a new file is started, 0 for no limit. All
// versions of one key stay in one file; the read path relies on that. A delete
// mark is dropped too if deeper reports that no older table below can hold the
// key; deeper nil means that there may always be one.
func (db *DB) writeTables(src base.Iterator, limit int64, flush bool, deeper func(user []byte) bool) (out []manifest.Table, err error) {
	needed := db.oldestNeeded()
	var w *sstable.Writer
	var num uint64
	var closeFile func() error

	finish := func() error {
		info, err := w.Finish()
		w = nil
		if cerr := closeFile(); err == nil {
			err = cerr
		}
		if err != nil {
			return err
		}
		out = append(out, manifest.Table{
			Num: num, Size: info.Size, Entries: info.Entries, Deletes: info.Deletes, Old: info.Old,
			Smallest: info.Smallest, Largest: info.Largest,
		})
		if flush {
			db.stats.flushed.Add(uint64(info.Size))
		} else {
			db.stats.compacted.Add(uint64(info.Size))
		}
		return nil
	}
	defer func() {
		if w != nil {
			closeFile()
		}
		if err != nil {
			for _, t := range out {
				db.fs.Remove(sstable.FileName(db.dir, t.Num))
			}
			if w != nil {
				db.fs.Remove(sstable.FileName(db.dir, num))
			}
			out = nil
		}
	}()

	var user []byte
	first, hidden := true, false
	for src.First(); src.Valid(); src.Next() {
		k := src.Key()
		if first || !bytes.Equal(k.User, user) {
			first, hidden = false, false
			user = append(user[:0], k.User...)
			if w != nil && limit > 0 && w.Size() >= limit {
				if err := finish(); err != nil {
					return nil, err
				}
				if db.stopped() {
					return nil, ErrClosed
				}
			}
		}
		if hidden {
			continue // a newer version is what every reader sees
		}
		if k.Seq <= needed {
			hidden = true
			if k.Kind == base.Delete && deeper != nil && !deeper(k.User) {
				continue
			}
		}
		if w == nil {
			num = db.nextFile.Add(1)
			f, err := db.fs.Create(sstable.FileName(db.dir, num))
			if err != nil {
				return nil, err
			}
			w, closeFile = sstable.NewWriter(f, db.opt.BlockSize), f.Close
		}
		if err := w.Add(k, src.Value()); err != nil {
			return nil, err
		}
	}
	if err := src.Err(); err != nil {
		return nil, err
	}
	if w != nil {
		if err := finish(); err != nil {
			return nil, err
		}
	}
	if len(out) > 0 {
		if err := db.fs.SyncDir(db.dir); err != nil {
			return nil, err
		}
	}
	return out, nil
}

func (db *DB) stopped() bool {
	select {
	case <-db.stop:
		return true
	default:
		return false
	}
}

// install makes a change to the set of tables take effect: first in the
// manifest on stable storage, then for readers. edit changes the levels, and
// may change man.
func (db *DB) install(added []manifest.Table, flushed *memHandle, edit func(levels *[numLevels][]*table, added []*table)) error {
	tables := make([]*table, 0, len(added))
	for _, m := range added {
		t, err := db.openTable(m)
		if err != nil {
			return err
		}
		tables = append(tables, t)
	}
	db.installMu.Lock()
	defer db.installMu.Unlock()
	db.mu.Lock()
	cur := db.state
	db.mu.Unlock()

	levels := cur.levels
	edit(&levels, tables)
	man := db.man
	man.NextFile = db.nextFile.Load()
	man.Levels = describe(levels)
	if err := checkLevels(man.Levels); err != nil {
		return fmt.Errorf("internal error: %w", err)
	}
	if flushed != nil {
		// The next memtable's log is now the oldest one needed.
		db.mu.Lock()
		if len(db.state.imm) > 1 {
			man.Log = db.state.imm[1].log
		} else {
			man.Log = db.state.mem.log
		}
		db.mu.Unlock()
		man.LastSeq = flushed.MaxSeq()
	}
	if err := manifest.Save(db.fs, db.dir, &man); err != nil {
		return err
	}
	db.man = man

	// Writers may have switched memtables while the manifest was written, so
	// take those from the newest state. Only this function changes the levels.
	db.mu.Lock()
	old := db.state
	imm := old.imm
	if flushed != nil {
		imm = imm[1:]
	}
	db.state = newState(old.mem, imm, levels)
	db.cond.Broadcast()
	db.mu.Unlock()
	old.unref()
	return nil
}

// flushOne writes the oldest full memtable to level 0. It reports false if
// there is none.
func (db *DB) flushOne() (bool, error) {
	db.mu.Lock()
	if len(db.state.imm) == 0 {
		db.mu.Unlock()
		return false, nil
	}
	m := db.state.imm[0]
	db.mu.Unlock()

	added, err := db.writeTables(m.Iter(), 0, true, nil)
	if err != nil {
		return false, err
	}
	err = db.install(added, m, func(levels *[numLevels][]*table, added []*table) {
		levels[0] = append(slices.Clone(levels[0]), added...)
	})
	if err != nil {
		return false, err
	}
	db.stats.flushes.Add(1)
	db.fs.Remove(wal.FileName(db.dir, m.log)) // on failure the next Open does it
	return true, nil
}

// compaction merges tables of one level into the next, or rewrites the deepest
// level in place.
type compaction struct {
	level, out int
	inputs     [2][]*table // from level, and from out if that is another one
	s          *state      // keeps the inputs alive
}

func (db *DB) levelLimit(level int) int64 {
	limit := db.opt.LevelSize
	for ; level > 1; level-- {
		limit *= db.opt.LevelRatio
	}
	return limit
}

func levelSize(l []*table) (n int64) {
	for _, t := range l {
		n += t.Size
	}
	return n
}

// pick chooses the level that exceeds its limit the most. It returns nil if
// none does. The caller must release c.s.
func (db *DB) pick() *compaction {
	db.mu.Lock()
	defer db.mu.Unlock()
	s := db.state
	level, best := -1, 1.0
	if score := float64(len(s.levels[0])) / float64(db.opt.L0Compact); score >= best {
		level, best = 0, score
	}
	for i := 1; i < numLevels-1; i++ {
		if score := float64(levelSize(s.levels[i])) / float64(db.levelLimit(i)); score > best {
			level, best = i, score
		}
	}
	if level < 0 {
		return nil
	}
	c := &compaction{level: level, out: level + 1, s: s}
	if level == 0 {
		c.inputs[0] = s.levels[0] // they overlap, so all of them
	} else {
		// Go round the key range, so that every table gets its turn.
		l := s.levels[level]
		i := slices.IndexFunc(l, func(t *table) bool { return bytes.Compare(t.Smallest, db.pointers[level]) > 0 })
		c.inputs[0] = l[max(i, 0):][:1]
	}
	c.addOverlap()
	s.refs.Add(1)
	return c
}

// addOverlap adds the tables of the next level that share keys with the inputs.
func (c *compaction) addOverlap() {
	lo, hi := c.inputs[0][0].Smallest, c.inputs[0][0].Largest
	for _, t := range c.inputs[0] {
		if bytes.Compare(t.Smallest, lo) < 0 {
			lo = t.Smallest
		}
		if bytes.Compare(t.Largest, hi) > 0 {
			hi = t.Largest
		}
	}
	for _, t := range c.s.levels[c.out] {
		if t.overlaps(lo, hi) {
			c.inputs[1] = append(c.inputs[1], t)
		}
	}
}

func (db *DB) compactOne() (bool, error) {
	c := db.pick()
	if c == nil {
		return false, nil
	}
	defer c.s.unref()
	return true, db.run(c)
}

func (db *DB) run(c *compaction) error {
	start := time.Now()
	src := &mergeIter{}
	if c.level == 0 {
		for _, t := range c.inputs[0] {
			src.all = append(src.all, t.r.Iter(false))
		}
	} else {
		src.all = append(src.all, &levelIter{tables: c.inputs[0]})
	}
	src.all = append(src.all, &levelIter{tables: c.inputs[1]})

	added, err := db.writeTables(src, db.opt.TableSize, false, func(user []byte) bool {
		for _, l := range c.s.levels[c.out+1:] {
			if find(l, user) != nil {
				return true
			}
		}
		return false
	})
	if err != nil {
		return err
	}
	gone := map[uint64]bool{}
	for _, in := range c.inputs {
		for _, t := range in {
			gone[t.Num] = true
		}
	}
	err = db.install(added, nil, func(levels *[numLevels][]*table, added []*table) {
		keep := func(l []*table) []*table {
			return slices.DeleteFunc(slices.Clone(l), func(t *table) bool { return gone[t.Num] })
		}
		levels[c.level] = keep(levels[c.level])
		next := append(keep(levels[c.out]), added...)
		slices.SortFunc(next, func(a, b *table) int { return bytes.Compare(a.Smallest, b.Smallest) })
		levels[c.out] = next
	})
	if err != nil {
		return err
	}
	db.pointers[c.level] = c.inputs[0][len(c.inputs[0])-1].Smallest
	db.stats.compactions.Add(1)
	db.stats.compactTime.Add(int64(time.Since(start)))
	return nil
}

// compactAll merges everything into one level.
func (db *DB) compactAll() error {
	for level := 0; level < numLevels; level++ {
		db.mu.Lock()
		s := db.state
		deepest := 0
		for i, l := range s.levels {
			if len(l) > 0 {
				deepest = i
			}
		}
		garbage := 0
		for _, t := range s.levels[level] {
			garbage += t.Deletes + t.Old
		}
		last := level > 0 && level >= deepest
		if len(s.levels[level]) == 0 || (last && garbage == 0) {
			db.mu.Unlock()
			continue
		}
		s.refs.Add(1)
		db.mu.Unlock()
		c := &compaction{level: level, out: level + 1, s: s}
		c.inputs[0] = s.levels[level]
		if last {
			c.out = level
		} else {
			c.addOverlap()
		}
		err := db.run(c)
		s.unref()
		if err != nil {
			return err
		}
	}
	return nil
}

// Compact flushes the memtable and merges all tables into one level, which
// removes every deleted and overwritten version that no snapshot needs.
func (db *DB) Compact() error {
	if err := db.flushAll(); err != nil {
		return err
	}
	if db.opt.inline {
		db.commitMu.Lock()
		defer db.commitMu.Unlock()
		if err := db.compactAll(); err != nil {
			return db.fail(err)
		}
		return nil
	}
	db.mu.Lock()
	defer db.mu.Unlock()
	db.manual++
	want := db.manual
	db.cond.Broadcast()
	for db.manualDone < want {
		if db.stopping {
			return ErrClosed
		}
		if err := db.Err(); err != nil {
			return err
		}
		db.cond.Wait()
	}
	return nil
}

// flushAll writes everything that is in memory now to tables.
func (db *DB) flushAll() error {
	db.commitMu.Lock()
	if err := db.writable(); err != nil {
		db.commitMu.Unlock()
		return err
	}
	db.mu.Lock()
	m := db.state.mem
	if imm := db.state.imm; m.Len() == 0 && len(imm) > 0 {
		m = imm[len(imm)-1] // on its way already, but not there yet
	}
	current := m == db.state.mem
	db.mu.Unlock()
	if current && m.Len() > 0 {
		if err := db.rotate(); err != nil {
			db.commitMu.Unlock()
			return err
		}
	}
	db.commitMu.Unlock()

	db.mu.Lock()
	defer db.mu.Unlock()
	for slices.Contains(db.state.imm, m) {
		if db.stopping {
			return ErrClosed
		}
		if err := db.Err(); err != nil {
			return err
		}
		db.cond.Wait()
	}
	return nil
}

func (db *DB) flushLoop() {
	defer db.workers.Done()
	for {
		db.mu.Lock()
		for len(db.state.imm) == 0 && !db.stopping {
			db.cond.Wait()
		}
		stop := db.stopping
		db.mu.Unlock()
		if stop || db.Err() != nil {
			return
		}
		if _, err := db.flushOne(); err != nil {
			db.fail(err)
			return
		}
	}
}

func (db *DB) compactLoop() {
	defer db.workers.Done()
	for {
		if db.stopped() || db.Err() != nil {
			return
		}
		db.mu.Lock()
		seen := db.state
		manual := db.manual
		all := manual > db.manualDone
		db.mu.Unlock()
		var did bool
		var err error
		if all {
			did, err = true, db.compactAll()
		} else {
			did, err = db.compactOne()
		}
		if err == ErrClosed {
			return
		}
		if err != nil {
			db.fail(err)
			return
		}
		if !did && db.opt.beforeIdle != nil {
			db.opt.beforeIdle()
		}
		db.mu.Lock()
		if all {
			db.manualDone = manual
			db.cond.Broadcast()
		}
		// Any change of state may make a compaction due, also one that came
		// after compactOne had looked.
		if !did && db.state == seen && !db.stopping && db.manual == db.manualDone && db.Err() == nil {
			db.cond.Wait()
		}
		db.mu.Unlock()
	}
}

func (db *DB) syncLoop() {
	defer db.workers.Done()
	tick := time.NewTicker(db.opt.SyncEvery)
	defer tick.Stop()
	for {
		select {
		case <-db.stop:
			return
		case <-tick.C:
			// Not db.Sync: that takes commitMu, which Close holds while it waits
			// for this goroutine.
			if db.settle(db.visible.Load(), true) != nil {
				return
			}
		}
	}
}

// runInline does the work of the background tasks at once. commitMu is held.
func (db *DB) runInline() error {
	for _, step := range []func() (bool, error){db.flushOne, db.compactOne} {
		for more := true; more; {
			var err error
			if more, err = step(); err != nil {
				return db.fail(err)
			}
		}
	}
	return nil
}
