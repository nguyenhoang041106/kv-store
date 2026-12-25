package kv

import (
	"sync/atomic"
	"time"
)

type counters struct {
	commits, syncs, gets, scans   atomic.Uint64
	userBytes, flushed, compacted atomic.Uint64
	flushes, compactions, stalls  atomic.Uint64
	stallTime, compactTime        atomic.Int64
}

// LevelStats describes one level of tables.
type LevelStats struct {
	Tables  int   `json:"tables"`
	Bytes   int64 `json:"bytes"`
	Limit   int64 `json:"limit"` // for level 0 a number of tables
	Entries int   `json:"entries"`
	Deletes int   `json:"deletes"`
}

// Stats is a set of figures about a database since it was opened.
type Stats struct {
	Sync          string        `json:"sync"`
	LastWrite     uint64        `json:"last_write"` // sequence number
	MemtableBytes int64         `json:"memtable_bytes"`
	MemtableLimit int64         `json:"memtable_limit"`
	MemtableKeys  int           `json:"memtable_entries"`
	FullMemtables int           `json:"full_memtables"`
	LogBytes      int64         `json:"log_bytes"`
	Levels        []LevelStats  `json:"levels"`
	Snapshots     int           `json:"snapshots"`
	Commits       uint64        `json:"commits"`
	Syncs         uint64        `json:"syncs"` // of the log
	Gets          uint64        `json:"gets"`
	Scans         uint64        `json:"scans"`
	UserBytes     uint64        `json:"user_bytes"`      // encoded batches
	FlushedBytes  uint64        `json:"flushed_bytes"`   // written to level 0
	CompactBytes  uint64        `json:"compacted_bytes"` // written by compaction
	Flushes       uint64        `json:"flushes"`
	Compactions   uint64        `json:"compactions"`
	CompactTime   time.Duration `json:"compact_time_ns"`
	Stalls        uint64        `json:"stalls"`
	StallTime     time.Duration `json:"stall_time_ns"`
	CacheHits     uint64        `json:"cache_hits"`
	CacheMisses   uint64        `json:"cache_misses"`
	Recovery      Recovery      `json:"recovery"`
	Error         string        `json:"error,omitempty"`
}

// Stats returns current figures.
func (db *DB) Stats() Stats {
	c := &db.stats
	st := Stats{
		Sync: db.opt.Sync.String(), LastWrite: db.visible.Load(), MemtableLimit: db.opt.MemtableSize,
		Commits: c.commits.Load(), Syncs: c.syncs.Load(), Gets: c.gets.Load(), Scans: c.scans.Load(),
		UserBytes: c.userBytes.Load(), FlushedBytes: c.flushed.Load(), CompactBytes: c.compacted.Load(),
		Flushes: c.flushes.Load(), Compactions: c.compactions.Load(), CompactTime: time.Duration(c.compactTime.Load()),
		Stalls: c.stalls.Load(), StallTime: time.Duration(c.stallTime.Load()),
		Recovery: db.recovery,
	}
	st.CacheHits, st.CacheMisses = db.cache.Stats()
	if err := db.Err(); err != nil {
		st.Error = err.Error()
	}
	db.dur.mu.Lock()
	st.LogBytes = db.dur.log.Size()
	db.dur.mu.Unlock()
	s, _, err := db.acquire()
	if err != nil {
		return st
	}
	defer s.unref()
	db.mu.Lock()
	for _, n := range db.snapshots {
		st.Snapshots += n
	}
	db.mu.Unlock()
	st.MemtableBytes, st.MemtableKeys, st.FullMemtables = s.mem.Size(), s.mem.Len(), len(s.imm)
	for i, l := range s.levels {
		ls := LevelStats{Tables: len(l), Bytes: levelSize(l), Limit: db.levelLimit(i)}
		if i == 0 {
			ls.Limit = int64(db.opt.L0Compact)
		}
		for _, t := range l {
			ls.Entries += t.Entries
			ls.Deletes += t.Deletes
		}
		st.Levels = append(st.Levels, ls)
	}
	return st
}
