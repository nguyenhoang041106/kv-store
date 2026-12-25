// Package kv is an embedded, durable key-value store.
//
// Writes go to a write-ahead log and to a sorted table in memory. Full memory
// tables are written to sorted files, which a background task merges level by
// level (a log-structured merge tree). docs/how-it-works.md explains the design.
package kv

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"sync"
	"sync/atomic"
	"time"

	"github.com/nguyenhoang041106/kv-store/internal/base"
	"github.com/nguyenhoang041106/kv-store/internal/manifest"
	"github.com/nguyenhoang041106/kv-store/internal/sstable"
	"github.com/nguyenhoang041106/kv-store/internal/vfs"
	"github.com/nguyenhoang041106/kv-store/internal/wal"
)

var (
	// ErrClosed is returned after Close.
	ErrClosed = errors.New("kv: database is closed")
	// ErrCorrupt is wrapped by errors that mean stored data is damaged.
	ErrCorrupt = base.ErrCorrupt
	// ErrLocked means another process has the database open.
	ErrLocked = vfs.ErrLocked
	// ErrReadOnly is wrapped by the error of every write after a write to disk
	// has failed. Reads still work. Reopening the database recovers everything
	// that was acknowledged.
	ErrReadOnly = errors.New("kv: writes are stopped after a disk error")
)

// DB is an open database. It is safe for concurrent use.
//
// Locks are taken in this order: commitMu, installMu, mu. dur.mu is taken with
// commitMu held or alone.
type DB struct {
	dir   string
	opt   Options
	fs    vfs.FS
	lock  io.Closer
	cache *sstable.Cache

	// commitMu puts writes into one order: it covers handing out sequence
	// numbers, adding to the memtable, appending to the log, and switching to a
	// new log and memtable.
	commitMu sync.Mutex
	lastSeq  uint64 // newest sequence number handed out
	closed   bool

	// dur keeps track of how far the log has got.
	dur struct {
		mu      sync.Mutex
		cond    sync.Cond
		log     *wal.Writer // changed only with commitMu held as well
		written stage       // handed to the operating system: outlives this process
		synced  stage       // on stable storage: outlives a power cut
	}

	// visible is the newest sequence number that readers may see. It only moves
	// once the write is as safe as the sync mode promises, so nobody ever reads a
	// value and then loses it to a crash that the mode protects from.
	visible atomic.Uint64

	// installMu covers replacing the manifest and the state that goes with it.
	installMu sync.Mutex
	man       manifest.Manifest

	// mu covers the fields below. It is never held during disk access.
	mu         sync.Mutex
	cond       sync.Cond // signalled when the state changes or an error occurs
	state      *state
	snapshots  map[uint64]int
	manual     int // calls of Compact so far, and how many of them are done
	manualDone int
	stopping   bool

	nextFile  atomic.Uint64
	keepFiles atomic.Bool
	failure   atomic.Pointer[error]
	workers   sync.WaitGroup
	stop      chan struct{}
	pointers  [numLevels][]byte // where the last compaction of a level ended

	stats    counters
	recovery Recovery
}

// stage is one step on the way of the log to the disk.
type stage struct {
	busy bool   // somebody is taking this step now
	upTo uint64 // all writes up to this number have taken it
}

// fail stops all further writes. The first error is kept.
func (db *DB) fail(err error) error {
	if db.failure.Load() == nil {
		err = fmt.Errorf("%w: %w", ErrReadOnly, err)
		db.failure.CompareAndSwap(nil, &err)
	}
	db.mu.Lock()
	db.cond.Broadcast()
	db.mu.Unlock()
	db.dur.mu.Lock()
	db.dur.cond.Broadcast()
	db.dur.mu.Unlock()
	return *db.failure.Load()
}

// Err returns the error that stopped writes, or nil.
func (db *DB) Err() error {
	if p := db.failure.Load(); p != nil {
		return *p
	}
	return nil
}

// Put sets key to value.
func (db *DB) Put(key, value []byte) error {
	var b Batch
	b.Put(key, value)
	return db.Apply(&b)
}

// Delete removes key. Removing a key that does not exist is not an error.
func (db *DB) Delete(key []byte) error {
	var b Batch
	b.Delete(key)
	return db.Apply(&b)
}

// Apply performs all writes of a batch as one. When it returns nil, the writes
// are as safe as the sync mode promises.
func (db *DB) Apply(b *Batch) error {
	seq, err := db.ApplyAsync(b)
	if err != nil {
		return err
	}
	return db.WaitDurable(seq)
}

// ApplyAsync puts a batch in order and returns without waiting for the disk.
// The writes are neither safe nor visible to readers until WaitDurable returns
// nil for the returned number. Waiting once for the last of many batches covers
// them all.
func (db *DB) ApplyAsync(b *Batch) (seq uint64, err error) {
	db.commitMu.Lock()
	defer db.commitMu.Unlock()
	return db.commit(b)
}

// commit adds a batch to the memtable and the log. commitMu is held.
func (db *DB) commit(b *Batch) (seq uint64, err error) {
	if b.err != nil {
		return 0, b.err
	}
	if b.used {
		return 0, errUsed
	}
	if err := db.writable(); err != nil {
		return 0, err
	}
	if b.n == 0 {
		return db.lastSeq, nil
	}
	mem, err := db.makeRoom()
	if err != nil {
		return 0, err
	}
	b.used = true
	binary.LittleEndian.PutUint64(b.rep, db.lastSeq+1)
	binary.LittleEndian.PutUint32(b.rep[8:], b.n)
	last := db.lastSeq + uint64(b.n)
	// Memtable first: once the record is in the log, a sync started by another
	// caller can cover it and make it visible at any moment.
	if _, _, err := decodeBatch(b.rep, mem.Add); err != nil {
		return 0, db.fail(err)
	}
	db.dur.log.Append(b.rep, last)
	db.lastSeq = last
	db.stats.commits.Add(1)
	db.stats.userBytes.Add(uint64(len(b.rep)))
	return last, nil
}

func (db *DB) writable() error {
	if db.closed {
		return ErrClosed
	}
	return db.Err()
}

// WaitDurable returns once all writes up to seq are as safe as the sync mode
// promises, or with an error if that can no longer happen.
//
// This is where group commit happens. The first caller to arrive syncs the log.
// Callers that arrive during that sync wait, and then one of them syncs once
// for everybody who has written in the meantime. In the other modes the same is
// done with a plain write to the file.
func (db *DB) WaitDurable(seq uint64) error {
	return db.settle(seq, db.opt.Sync == SyncAlways)
}

// settle returns once all writes up to seq are on stable storage or, without
// sync, with the operating system.
func (db *DB) settle(seq uint64, sync bool) error {
	d := &db.dur
	d.mu.Lock()
	defer d.mu.Unlock()
	st := &d.written
	if sync {
		st = &d.synced
	}
	for st.upTo < seq {
		if err := db.Err(); err != nil {
			return err
		}
		if st.busy {
			d.cond.Wait()
			continue
		}
		st.busy = true
		log := d.log
		d.mu.Unlock()
		var tag uint64
		var err error
		if sync {
			tag, err = log.Sync()
		} else {
			tag, err = log.Flush()
		}
		if err != nil {
			err = db.fail(err)
		}
		d.mu.Lock()
		st.busy = false
		d.cond.Broadcast()
		if err != nil {
			return err
		}
		d.written.upTo = max(d.written.upTo, tag)
		if sync {
			db.stats.syncs.Add(1)
			d.synced.upTo = max(d.synced.upTo, tag)
		}
		if db.opt.Sync == SyncAlways {
			db.visible.Store(d.synced.upTo)
		} else {
			db.visible.Store(d.written.upTo)
		}
	}
	return nil
}

// Sync puts all writes so far on stable storage, whatever the sync mode.
func (db *DB) Sync() error {
	db.commitMu.Lock()
	err, seq := db.writable(), db.lastSeq
	db.commitMu.Unlock()
	if err != nil {
		return err
	}
	return db.settle(seq, true)
}

// makeRoom returns the memtable to write to. If the current one is full it
// starts a new one, waiting first if flushes or compactions have fallen behind.
// commitMu is held.
func (db *DB) makeRoom() (*memHandle, error) {
	db.mu.Lock()
	var stalled time.Time
	for {
		if err := db.Err(); err != nil {
			db.mu.Unlock()
			return nil, err
		}
		s := db.state
		if s.mem.Size() < db.opt.MemtableSize {
			db.mu.Unlock()
			return s.mem, nil
		}
		if db.opt.inline || len(s.imm) < 2 && len(s.levels[0]) < db.opt.L0Stall {
			break
		}
		if stalled.IsZero() {
			stalled = time.Now()
			db.stats.stalls.Add(1)
		}
		db.cond.Wait()
	}
	db.mu.Unlock()
	if !stalled.IsZero() {
		db.stats.stallTime.Add(int64(time.Since(stalled)))
	}
	if err := db.rotate(); err != nil {
		return nil, err
	}
	db.mu.Lock()
	defer db.mu.Unlock()
	return db.state.mem, nil
}

// rotate starts a new log and memtable and leaves the old memtable to be
// flushed. commitMu is held.
//
// The old log is complete on stable storage before the new one exists. So if a
// log holds any record, every log before it was complete, and recovery can
// treat a gap in it as damage.
func (db *DB) rotate() error {
	if err := db.settle(db.lastSeq, true); err != nil {
		return err
	}
	if err := db.dur.log.Close(); err != nil {
		return db.fail(err)
	}
	num := db.nextFile.Add(1)
	log, err := wal.Create(db.fs, db.dir, num)
	if err != nil {
		return db.fail(err)
	}
	db.dur.mu.Lock()
	db.dur.log = log
	db.dur.mu.Unlock()

	db.mu.Lock()
	old := db.state
	imm := append(append([]*memHandle(nil), old.imm...), old.mem)
	db.state = newState(&memHandle{newMem(), num}, imm, old.levels)
	db.cond.Broadcast()
	db.mu.Unlock()
	old.unref()
	if db.opt.inline {
		return db.runInline()
	}
	return nil
}

// acquire returns the current state and the newest visible sequence number. Both
// are read under one lock: a compaction that starts later keeps everything a
// reader at this sequence number needs.
func (db *DB) acquire() (*state, uint64, error) {
	db.mu.Lock()
	defer db.mu.Unlock()
	if db.stopping {
		return nil, 0, ErrClosed
	}
	db.state.refs.Add(1)
	return db.state, db.visible.Load(), nil
}

// Get returns the value of key and whether it exists.
func (db *DB) Get(key []byte) (value []byte, ok bool, err error) {
	s, seq, err := db.acquire()
	if err != nil {
		return nil, false, err
	}
	defer s.unref()
	db.stats.gets.Add(1)
	return s.lookup(key, seq)
}

func (s *state) lookup(key []byte, seq uint64) ([]byte, bool, error) {
	v, ok, err := s.get(key, seq)
	if !ok || err != nil {
		return nil, false, err
	}
	return append(make([]byte, 0, len(v)), v...), true, nil
}

// Scan returns an iterator over the keys from start (included) to end
// (excluded). A nil end means no limit.
func (db *DB) Scan(start, end []byte) *Iterator {
	s, seq, err := db.acquire()
	if err != nil {
		return &Iterator{err: err}
	}
	db.stats.scans.Add(1)
	return newIterator(s, seq, start, end)
}

// Snapshot is a frozen view of the database.
type Snapshot struct {
	db  *DB
	seq uint64
	one sync.Once
}

// Snapshot returns a view of the database as it is now. It must be closed;
// until then, compaction keeps the versions it needs.
func (db *DB) Snapshot() (*Snapshot, error) {
	db.mu.Lock()
	defer db.mu.Unlock()
	if db.stopping {
		return nil, ErrClosed
	}
	seq := db.visible.Load()
	db.snapshots[seq]++
	return &Snapshot{db: db, seq: seq}, nil
}

// Get returns the value that key had when the snapshot was taken.
func (s *Snapshot) Get(key []byte) (value []byte, ok bool, err error) {
	st, _, err := s.db.acquire()
	if err != nil {
		return nil, false, err
	}
	defer st.unref()
	return st.lookup(key, s.seq)
}

// Scan is like DB.Scan on the frozen view.
func (s *Snapshot) Scan(start, end []byte) *Iterator {
	st, _, err := s.db.acquire()
	if err != nil {
		return &Iterator{err: err}
	}
	return newIterator(st, s.seq, start, end)
}

// Close releases the snapshot.
func (s *Snapshot) Close() {
	s.one.Do(func() {
		s.db.mu.Lock()
		defer s.db.mu.Unlock()
		if s.db.snapshots[s.seq]--; s.db.snapshots[s.seq] == 0 {
			delete(s.db.snapshots, s.seq)
		}
	})
}

// oldestNeeded returns the sequence number of the oldest view that is still in
// use. Of the versions of a key at or below it, only the newest matters.
func (db *DB) oldestNeeded() uint64 {
	db.mu.Lock()
	defer db.mu.Unlock()
	oldest := db.visible.Load()
	for seq := range db.snapshots {
		oldest = min(oldest, seq)
	}
	return oldest
}

// Tx reads and writes inside Update.
type Tx struct {
	db    *DB
	s     *state
	seq   uint64
	batch Batch
	own   map[string][]byte // nil value: deleted
}

// Get returns the value of key, including writes made earlier in the same Tx.
func (tx *Tx) Get(key []byte) (value []byte, ok bool, err error) {
	if v, mine := tx.own[string(key)]; mine {
		return bytes.Clone(v), v != nil, nil
	}
	return tx.s.lookup(key, tx.seq)
}

// Put sets key to value when the function given to Update returns nil.
func (tx *Tx) Put(key, value []byte) {
	tx.batch.Put(key, value)
	tx.own[string(key)] = append(make([]byte, 0, len(value)), value...)
}

// Delete removes key when the function given to Update returns nil.
func (tx *Tx) Delete(key []byte) {
	tx.batch.Delete(key)
	tx.own[string(key)] = nil
}

// Update runs fn, which may read and write, with no other write in between, and
// then performs its writes as one batch. If fn returns an error, nothing is
// written. fn should be quick, because all other writes wait for it, and must
// not call methods of the DB that write.
func (db *DB) Update(fn func(tx *Tx) error) error {
	seq, err := db.UpdateAsync(fn)
	if err != nil {
		return err
	}
	return db.WaitDurable(seq)
}

// UpdateAsync is Update without the wait for the disk. Nothing that fn has read
// or decided may be passed on until WaitDurable returns nil for the returned
// number, also if fn has written nothing.
func (db *DB) UpdateAsync(fn func(tx *Tx) error) (seq uint64, err error) {
	seq, fnErr, err := db.update(fn)
	if err == nil && fnErr != nil {
		// Wait without commitMu, so that others can write meanwhile.
		seq, err = 0, db.WaitDurable(seq)
	}
	if err == nil {
		err = fnErr
	}
	return seq, err
}

func (db *DB) update(fn func(tx *Tx) error) (seq uint64, fnErr, err error) {
	db.commitMu.Lock()
	defer db.commitMu.Unlock()
	if err := db.writable(); err != nil {
		return 0, nil, err
	}
	s, _, err := db.acquire()
	if err != nil {
		return 0, nil, err
	}
	defer s.unref()
	// Reads must see writes that are in the memtable but not yet on stable
	// storage, because this update comes after them. The caller learns the
	// outcome only after WaitDurable, even if nothing is written here, so that
	// no answer depends on a write that a power cut can still undo.
	tx := &Tx{db: db, s: s, seq: db.lastSeq, own: map[string][]byte{}}
	if err := fn(tx); err != nil {
		return db.lastSeq, err, nil
	}
	seq, err = db.commit(&tx.batch)
	return seq, nil, err
}

// Close stops background work, syncs the log and releases the files. Iterators
// that are still open stay usable.
func (db *DB) Close() error {
	db.commitMu.Lock()
	defer db.commitMu.Unlock()
	if db.closed {
		return ErrClosed
	}
	db.closed = true
	db.keepFiles.Store(true)
	db.mu.Lock()
	db.stopping = true
	db.cond.Broadcast()
	db.mu.Unlock()
	close(db.stop)
	db.workers.Wait()

	err := db.Err()
	if err == nil {
		err = db.settle(db.lastSeq, true)
	}
	if err == nil {
		err = db.dur.log.Close()
	} else {
		db.dur.log.Abandon()
	}
	db.state.unref()
	if lerr := db.lock.Close(); err == nil {
		err = lerr
	}
	return err
}
