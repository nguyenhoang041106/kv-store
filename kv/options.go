package kv

import (
	"time"

	"github.com/nguyenhoang041106/kv-store/internal/vfs"
)

// SyncMode says when writes reach stable storage.
type SyncMode int

const (
	// SyncAlways waits for stable storage before a write returns. A write that
	// has returned survives the death of the process and a power cut.
	SyncAlways SyncMode = iota
	// SyncInterval hands a write to the operating system before it returns and
	// syncs in the background every SyncEvery. A write that has returned
	// survives the death of the process. A power cut may lose the last writes.
	SyncInterval
	// SyncNever is like SyncInterval, but syncs only when a log file is full and
	// at Close.
	SyncNever
)

func (m SyncMode) String() string {
	return [...]string{"always", "interval", "never"}[m]
}

const (
	// MaxKeySize and MaxValueSize are the limits for one key and one value.
	MaxKeySize   = 64 << 10
	MaxValueSize = 64 << 20
	// MaxBatchSize limits the encoded size of a batch.
	MaxBatchSize = 256 << 20
)

// Options tune a database. The zero value is ready for use.
type Options struct {
	Sync SyncMode
	// SyncEvery is the pause between syncs with SyncInterval. Default 1 s.
	SyncEvery time.Duration

	// MemtableSize is how much is collected in memory before it is written to a
	// table file. Default 16 MiB.
	MemtableSize int64
	// TableSize is the size at which compaction starts a new table. Default 8 MiB.
	TableSize int64
	// BlockSize is the unit in which tables are read. Default 4 KiB.
	BlockSize int
	// CacheSize is the memory for table blocks. Default 64 MiB, negative for none.
	CacheSize int64
	// L0Compact and L0Stall are the numbers of tables in level 0 at which
	// compaction starts and at which writers have to wait. Defaults 4 and 12.
	L0Compact, L0Stall int
	// LevelSize is the size limit of level 1; every further level may be
	// LevelRatio times as large. Defaults 64 MiB and 10.
	LevelSize  int64
	LevelRatio int64

	// fs replaces the real file system in tests.
	fs vfs.FS
	// inline runs flushes and compactions inside the write that causes them, so
	// that a test sees the same order of file operations every time.
	inline bool
	// beforeIdle runs before the compaction task goes to sleep.
	beforeIdle func()
}

func (o Options) withDefaults() Options {
	def := func(p *int64, v int64) {
		if *p == 0 {
			*p = v
		}
	}
	defInt := func(p *int, v int) {
		if *p == 0 {
			*p = v
		}
	}
	if o.SyncEvery <= 0 {
		o.SyncEvery = time.Second
	}
	def(&o.MemtableSize, 16<<20)
	def(&o.TableSize, 8<<20)
	def(&o.CacheSize, 64<<20)
	def(&o.LevelSize, 64<<20)
	def(&o.LevelRatio, 10)
	defInt(&o.BlockSize, 4096)
	defInt(&o.L0Compact, 4)
	defInt(&o.L0Stall, 12)
	o.L0Stall = max(o.L0Stall, o.L0Compact)
	if o.fs == nil {
		o.fs = vfs.OS
	}
	return o
}
