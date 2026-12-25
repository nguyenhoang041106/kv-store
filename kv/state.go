package kv

import (
	"bytes"
	"fmt"
	"sort"
	"sync/atomic"

	"github.com/nguyenhoang041106/kv-store/internal/base"
	"github.com/nguyenhoang041106/kv-store/internal/manifest"
	"github.com/nguyenhoang041106/kv-store/internal/memtable"
	"github.com/nguyenhoang041106/kv-store/internal/sstable"
)

const numLevels = manifest.NumLevels

// memHandle is a memtable together with the log that holds the same writes.
type memHandle struct {
	*memtable.Table
	log uint64
}

// table is an open table file. It is deleted from disk when the last state
// that contains it is released, which cannot happen while a read uses it.
type table struct {
	manifest.Table
	r    *sstable.Reader
	db   *DB
	refs atomic.Int32
}

func (t *table) unref() {
	if t.refs.Add(-1) != 0 {
		return
	}
	t.r.Close()
	if !t.db.keepFiles.Load() {
		// A failure leaves an orphan that the next Open removes.
		t.db.fs.Remove(sstable.FileName(t.db.dir, t.Num))
	}
}

// state is everything a read has to look at. It never changes; a flush or a
// compaction puts a new state in its place. Readers hold a reference for as
// long as they use it.
type state struct {
	mem    *memHandle
	imm    []*memHandle // full memtables waiting for their flush, oldest first
	levels [numLevels][]*table
	refs   atomic.Int32
}

func newState(mem *memHandle, imm []*memHandle, levels [numLevels][]*table) *state {
	s := &state{mem: mem, imm: imm, levels: levels}
	s.refs.Store(1)
	for _, l := range levels {
		for _, t := range l {
			t.refs.Add(1)
		}
	}
	return s
}

func (s *state) unref() {
	if s.refs.Add(-1) != 0 {
		return
	}
	for _, l := range s.levels {
		for _, t := range l {
			t.unref()
		}
	}
}

// find returns the table of a level other than 0 that may hold a user key.
func find(l []*table, user []byte) *table {
	i := sort.Search(len(l), func(i int) bool { return bytes.Compare(l[i].Largest, user) >= 0 })
	if i < len(l) && bytes.Compare(l[i].Smallest, user) <= 0 {
		return l[i]
	}
	return nil
}

func (t *table) overlaps(lo, hi []byte) bool {
	return bytes.Compare(t.Largest, lo) >= 0 && bytes.Compare(t.Smallest, hi) <= 0
}

// get returns the newest version of a user key not newer than seq. It looks
// from the newest data to the oldest and stops at the first hit.
func (s *state) get(user []byte, seq uint64) (value []byte, found bool, err error) {
	if v, kind, ok := s.mem.Get(user, seq); ok {
		return v, kind == base.Set, nil
	}
	for i := len(s.imm) - 1; i >= 0; i-- {
		if v, kind, ok := s.imm[i].Get(user, seq); ok {
			return v, kind == base.Set, nil
		}
	}
	for i := len(s.levels[0]) - 1; i >= 0; i-- {
		if t := s.levels[0][i]; t.overlaps(user, user) && t.r.MayContain(user) {
			v, kind, ok, err := t.r.Get(user, seq)
			if ok || err != nil {
				return v, kind == base.Set, err
			}
		}
	}
	for _, l := range s.levels[1:] {
		if t := find(l, user); t != nil && t.r.MayContain(user) {
			v, kind, ok, err := t.r.Get(user, seq)
			if ok || err != nil {
				return v, kind == base.Set, err
			}
		}
	}
	return nil, false, nil
}

// describe lists the tables in the form the manifest stores.
func describe(levels [numLevels][]*table) (out [numLevels][]manifest.Table) {
	for i, l := range levels {
		for _, t := range l {
			out[i] = append(out[i], t.Table)
		}
	}
	return out
}

// checkLevels verifies what the read path relies on: sorted keys inside each
// table and no overlap between tables of one level below 0.
func checkLevels(levels [numLevels][]manifest.Table) error {
	for i, l := range levels {
		for j, t := range l {
			if bytes.Compare(t.Smallest, t.Largest) > 0 {
				return base.Corruptf("table %d: smallest key after largest", t.Num)
			}
			if i > 0 && j > 0 && bytes.Compare(l[j-1].Largest, t.Smallest) >= 0 {
				return base.Corruptf("level %d: tables %d and %d overlap", i, l[j-1].Num, t.Num)
			}
		}
	}
	return nil
}

func (db *DB) openTable(m manifest.Table) (*table, error) {
	f, err := db.fs.Open(sstable.FileName(db.dir, m.Num))
	if err != nil {
		return nil, err
	}
	size, err := f.Size()
	if err == nil && size != m.Size {
		err = base.Corruptf("%06d.sst has %d bytes, the manifest says %d", m.Num, size, m.Size)
	}
	if err == nil {
		var r *sstable.Reader
		if r, err = sstable.Open(f, m.Num, db.cache); err == nil {
			if r.Entries() == m.Entries {
				return &table{Table: m, r: r, db: db}, nil
			}
			err = base.Corruptf("%06d.sst has %d entries, the manifest says %d", m.Num, r.Entries(), m.Entries)
		}
	}
	f.Close()
	return nil, fmt.Errorf("open table: %w", err)
}
