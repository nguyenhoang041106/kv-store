// Package simfs is an in-memory file system that can lose power.
//
// It keeps two views of the disk: what a running program sees, and what is
// guaranteed to be on stable storage. A write moves from the first to the
// second only when the file is synced; a create, rename or remove only when its
// directory is synced. PowerCut builds the disk as it might look afterwards:
// everything that was synced, plus an arbitrary part of what was not, because a
// real disk may have written some of it early and in any order.
//
// The model is deliberately harsher than most real file systems. ext4, for
// example, keeps the order of renames and removes in one directory; here they
// may be lost independently of each other.
package simfs

import (
	"errors"
	"fmt"
	"io"
	"io/fs"
	"math/rand"
	"path"
	"path/filepath"
	"sort"
	"sync"

	"github.com/nguyenhoang041106/kv-store/internal/vfs"
)

// SectorSize is the unit in which unsynced data survives or is lost.
const SectorSize = 512

var (
	// ErrPowerCut is returned by every operation after the power was cut.
	ErrPowerCut = errors.New("simfs: power cut")
	// ErrSync is the injected sync failure.
	ErrSync = errors.New("simfs: injected sync failure")
	// ErrNoSpace is the injected full disk.
	ErrNoSpace = errors.New("simfs: no space left on device")
)

type write struct {
	off  int64
	data []byte
}

type inode struct {
	data    []byte // what readers see
	durable []byte // what survives for certain
	pending []write
}

type dirOp struct {
	kind     byte // 'c' create or link, 'm' rename, 'r' remove
	name, to string
	node     *inode
}

// Faults are defects that can be switched on to check that the crash tests
// notice them, or to exercise error handling.
type Faults struct {
	// IgnoreFileSync and IgnoreDirSync make the disk lie: sync reports success
	// but nothing becomes durable.
	IgnoreFileSync bool
	IgnoreDirSync  bool
	// FailSyncAt makes the n-th file sync from now (counting from 1) fail. As on
	// Linux, the unsynced data is then dropped and a later sync succeeds.
	FailSyncAt int
	// FreeBytes limits further writes when Limited is true.
	Limited   bool
	FreeBytes int64
}

// FS implements vfs.FS.
type FS struct {
	mu      sync.Mutex
	live    map[string]*inode
	durable map[string]*inode
	dirOps  []dirOp
	locks   map[string]bool

	ops     int
	cutAt   int // cut the power at this operation, 0 for never
	dead    bool
	faults  Faults
	syncs   int
	onEvent func(string)
}

// New returns an empty disk.
func New() *FS {
	return &FS{live: map[string]*inode{}, durable: map[string]*inode{}, locks: map[string]bool{}}
}

// Ops returns how many operations that change the disk have been made.
func (f *FS) Ops() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.ops
}

// CutPowerAt makes the n-th changing operation, counted from the creation of
// the file system, the last one. That operation itself may or may not reach the
// disk; it and everything after it returns ErrPowerCut.
func (f *FS) CutPowerAt(n int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.cutAt = n
}

// SetFaults replaces the active faults.
func (f *FS) SetFaults(x Faults) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.faults = x
	f.syncs = 0
}

// OnEvent calls fn with a line of text for each changing operation.
func (f *FS) OnEvent(fn func(string)) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.onEvent = fn
}

// step counts one changing operation. It reports whether the operation still
// has an effect, and whether the caller sees an error afterwards.
func (f *FS) step(format string, args ...any) (effect bool, err error) {
	if f.dead {
		return false, ErrPowerCut
	}
	f.ops++
	if f.onEvent != nil {
		f.onEvent(fmt.Sprintf("%d ", f.ops) + fmt.Sprintf(format, args...))
	}
	if f.cutAt > 0 && f.ops >= f.cutAt {
		f.dead = true
		return true, ErrPowerCut
	}
	return true, nil
}

// Survival says how much of the unsynced state is still there after a cut.
type Survival int

const (
	// LoseAll keeps only what was synced.
	LoseAll Survival = iota
	// KeepAll keeps everything, as when only the process dies.
	KeepAll
	// KeepSome keeps each unsynced sector and each unsynced directory change
	// with a probability that itself varies from one cut to the next.
	KeepSome
)

// PowerCut returns the disk as found after the power comes back. The receiver
// is dead from then on.
func (f *FS) PowerCut(s Survival, rng *rand.Rand) *FS {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.dead = true

	p := 0.0
	switch s {
	case KeepAll:
		p = 1
	case KeepSome:
		p = []float64{0.1, 0.5, 0.9}[rng.Intn(3)]
	}
	keep := func() bool { return p == 1 || (p > 0 && rng.Float64() < p) }

	names := make(map[string]*inode, len(f.durable))
	for n, i := range f.durable {
		names[n] = i
	}
	for _, op := range f.dirOps {
		if !keep() {
			continue
		}
		switch op.kind {
		case 'c':
			names[op.name] = op.node
		case 'm':
			if names[op.name] == op.node {
				delete(names, op.name)
			}
			names[op.to] = op.node
		case 'r':
			if names[op.name] == op.node {
				delete(names, op.name)
			}
		}
	}

	after := New()
	copies := map[*inode]*inode{}
	sorted := make([]string, 0, len(names))
	for n := range names {
		sorted = append(sorted, n)
	}
	sort.Strings(sorted)
	for _, name := range sorted {
		old := names[name]
		c := copies[old]
		if c == nil {
			d := append([]byte(nil), old.durable...)
			for _, w := range old.pending {
				d = surviving(d, w, keep)
			}
			c = &inode{data: d, durable: append([]byte(nil), d...)}
			copies[old] = c
		}
		after.live[name] = c
		after.durable[name] = c
	}
	return after
}

// surviving applies the sectors of w that reached the disk to d. A gap left by
// a lost sector reads as zeros, or is simply missing if nothing follows it.
func surviving(d []byte, w write, keep func() bool) []byte {
	for start := int64(0); start < int64(len(w.data)); {
		end := min(int64(len(w.data)), (w.off+start)/SectorSize*SectorSize+SectorSize-w.off)
		if keep() {
			d = writeAt(d, w.off+start, w.data[start:end])
		}
		start = end
	}
	return d
}

func writeAt(d []byte, off int64, p []byte) []byte {
	if need := off + int64(len(p)); need > int64(len(d)) {
		if need > int64(cap(d)) {
			bigger := make([]byte, need, need*2)
			copy(bigger, d)
			d = bigger
		} else {
			old := len(d)
			d = d[:need]
			clear(d[old:])
		}
	}
	copy(d[off:], p)
	return d
}

// Contents returns a copy of a file as a running program sees it.
func (f *FS) Contents(name string) []byte {
	f.mu.Lock()
	defer f.mu.Unlock()
	n := f.live[clean(name)]
	if n == nil {
		return nil
	}
	return append([]byte(nil), n.data...)
}

// SetContents replaces a file on the live and the durable disk, to plant damage.
func (f *FS) SetContents(name string, b []byte) {
	f.mu.Lock()
	defer f.mu.Unlock()
	n := &inode{data: append([]byte(nil), b...), durable: append([]byte(nil), b...)}
	f.live[clean(name)] = n
	f.durable[clean(name)] = n
}

// Clone copies the live view into a new disk on which everything is durable.
func (f *FS) Clone() *FS {
	f.mu.Lock()
	defer f.mu.Unlock()
	c := New()
	for n, i := range f.live {
		x := &inode{data: append([]byte(nil), i.data...), durable: append([]byte(nil), i.data...)}
		c.live[n] = x
		c.durable[n] = x
	}
	return c
}

func clean(name string) string { return path.Clean(filepath.ToSlash(name)) }

func notExist(op, name string) error {
	return &fs.PathError{Op: op, Path: name, Err: fs.ErrNotExist}
}

type file struct {
	fs       *FS
	node     *inode
	name     string
	writable bool
	closed   bool
}

func (f *FS) Create(name string) (vfs.File, error) {
	name = clean(name)
	f.mu.Lock()
	defer f.mu.Unlock()
	if !f.dead && f.live[name] != nil {
		return nil, &fs.PathError{Op: "create", Path: name, Err: fs.ErrExist}
	}
	effect, err := f.step("create %s", name)
	if effect {
		n := &inode{}
		f.live[name] = n
		f.dirOps = append(f.dirOps, dirOp{kind: 'c', name: name, node: n})
	}
	if err != nil {
		return nil, err
	}
	return &file{fs: f, node: f.live[name], name: name, writable: true}, nil
}

func (f *FS) Open(name string) (vfs.File, error) {
	name = clean(name)
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.dead {
		return nil, ErrPowerCut
	}
	n := f.live[name]
	if n == nil {
		return nil, notExist("open", name)
	}
	return &file{fs: f, node: n, name: name}, nil
}

func (f *FS) Rename(oldname, newname string) error {
	oldname, newname = clean(oldname), clean(newname)
	f.mu.Lock()
	defer f.mu.Unlock()
	n := f.live[oldname]
	if !f.dead && n == nil {
		return notExist("rename", oldname)
	}
	effect, err := f.step("rename %s %s", oldname, newname)
	if effect {
		delete(f.live, oldname)
		f.live[newname] = n
		f.dirOps = append(f.dirOps, dirOp{kind: 'm', name: oldname, to: newname, node: n})
	}
	return err
}

func (f *FS) Remove(name string) error {
	name = clean(name)
	f.mu.Lock()
	defer f.mu.Unlock()
	n := f.live[name]
	if !f.dead && n == nil {
		return notExist("remove", name)
	}
	effect, err := f.step("remove %s", name)
	if effect {
		delete(f.live, name)
		f.dirOps = append(f.dirOps, dirOp{kind: 'r', name: name, node: n})
	}
	return err
}

func (f *FS) Link(oldname, newname string) error {
	oldname, newname = clean(oldname), clean(newname)
	f.mu.Lock()
	defer f.mu.Unlock()
	n := f.live[oldname]
	if !f.dead && n == nil {
		return notExist("link", oldname)
	}
	if !f.dead && f.live[newname] != nil {
		return &fs.PathError{Op: "link", Path: newname, Err: fs.ErrExist}
	}
	effect, err := f.step("link %s %s", oldname, newname)
	if effect {
		f.live[newname] = n
		f.dirOps = append(f.dirOps, dirOp{kind: 'c', name: newname, node: n})
	}
	return err
}

func (f *FS) List(dir string) ([]string, error) {
	dir = clean(dir)
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.dead {
		return nil, ErrPowerCut
	}
	var names []string
	for n := range f.live {
		if path.Dir(n) == dir {
			names = append(names, path.Base(n))
		}
	}
	sort.Strings(names)
	return names, nil
}

// MkdirAll does nothing: directories exist as soon as something is in them.
func (f *FS) MkdirAll(string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.dead {
		return ErrPowerCut
	}
	return nil
}

func (f *FS) SyncDir(dir string) error {
	dir = clean(dir)
	f.mu.Lock()
	defer f.mu.Unlock()
	if _, err := f.step("syncdir %s", dir); err != nil {
		return err // the cut came before the sync finished: nothing is promised
	}
	if f.faults.IgnoreDirSync {
		return nil
	}
	rest := f.dirOps[:0:0]
	for _, op := range f.dirOps {
		if path.Dir(op.name) != dir {
			rest = append(rest, op)
			continue
		}
		switch op.kind {
		case 'c':
			f.durable[op.name] = op.node
		case 'm':
			delete(f.durable, op.name)
			f.durable[op.to] = op.node
		case 'r':
			delete(f.durable, op.name)
		}
	}
	f.dirOps = rest
	return nil
}

type lock struct {
	fs   *FS
	name string
}

func (l lock) Close() error {
	l.fs.mu.Lock()
	defer l.fs.mu.Unlock()
	delete(l.fs.locks, l.name)
	return nil
}

func (f *FS) Lock(name string) (io.Closer, error) {
	name = clean(name)
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.dead {
		return nil, ErrPowerCut
	}
	if f.locks[name] {
		return nil, fmt.Errorf("%s: %w", name, vfs.ErrLocked)
	}
	f.locks[name] = true
	return lock{f, name}, nil
}

func (x *file) Write(p []byte) (int, error) {
	f := x.fs
	f.mu.Lock()
	defer f.mu.Unlock()
	if x.closed || !x.writable {
		return 0, &fs.PathError{Op: "write", Path: x.name, Err: fs.ErrClosed}
	}
	short := error(nil)
	if f.faults.Limited && int64(len(p)) > f.faults.FreeBytes {
		p = p[:f.faults.FreeBytes]
		short = ErrNoSpace
	}
	effect, err := f.step("write %s %d", x.name, len(p))
	if effect {
		if f.faults.Limited {
			f.faults.FreeBytes -= int64(len(p))
		}
		off := int64(len(x.node.data))
		x.node.data = append(x.node.data, p...)
		x.node.pending = append(x.node.pending, write{off, append([]byte(nil), p...)})
	}
	if err != nil {
		return 0, err
	}
	return len(p), short
}

func (x *file) ReadAt(p []byte, off int64) (int, error) {
	f := x.fs
	f.mu.Lock()
	defer f.mu.Unlock()
	if x.closed {
		return 0, &fs.PathError{Op: "read", Path: x.name, Err: fs.ErrClosed}
	}
	if f.dead {
		return 0, ErrPowerCut
	}
	if off >= int64(len(x.node.data)) {
		return 0, io.EOF
	}
	n := copy(p, x.node.data[off:])
	if n < len(p) {
		return n, io.EOF
	}
	return n, nil
}

func (x *file) Sync() error {
	f := x.fs
	f.mu.Lock()
	defer f.mu.Unlock()
	if x.closed {
		return &fs.PathError{Op: "sync", Path: x.name, Err: fs.ErrClosed}
	}
	if _, err := f.step("sync %s", x.name); err != nil {
		return err
	}
	f.syncs++
	if f.faults.FailSyncAt > 0 && f.syncs == f.faults.FailSyncAt {
		x.node.pending = nil
		return ErrSync
	}
	if f.faults.IgnoreFileSync {
		return nil
	}
	for _, w := range x.node.pending {
		x.node.durable = writeAt(x.node.durable, w.off, w.data)
	}
	x.node.pending = nil
	return nil
}

func (x *file) Size() (int64, error) {
	x.fs.mu.Lock()
	defer x.fs.mu.Unlock()
	return int64(len(x.node.data)), nil
}

func (x *file) Close() error {
	x.fs.mu.Lock()
	defer x.fs.mu.Unlock()
	if x.closed {
		return &fs.PathError{Op: "close", Path: x.name, Err: fs.ErrClosed}
	}
	x.closed = true
	return nil
}
