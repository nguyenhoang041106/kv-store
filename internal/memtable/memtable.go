// Package memtable is the sorted in-memory table that holds the newest writes
// until they are written to a table file. It is a skip list.
//
// One goroutine may add while any number read. Readers take no lock: a node is
// complete before the pointer to it is published, and nodes never change or
// move afterwards.
package memtable

import (
	"math/rand/v2"
	"sync/atomic"

	"github.com/nguyenhoang041106/kv-store/internal/base"
)

const maxHeight = 16

type node struct {
	key   base.Key
	value []byte
	next  []atomic.Pointer[node]
}

// Table is a memtable.
type Table struct {
	head   *node
	height atomic.Int32
	size   atomic.Int64
	count  atomic.Int64
	maxSeq uint64
}

// New returns an empty table.
func New() *Table {
	t := &Table{head: &node{next: make([]atomic.Pointer[node], maxHeight)}}
	t.height.Store(1)
	return t
}

// nodeOverhead is roughly what an entry costs beyond its key and value.
const nodeOverhead = 96

// Add inserts a version of a key. The table keeps references to the key and
// value, so the caller must not change them. The same key and sequence number
// must not be added twice.
func (t *Table) Add(k base.Key, value []byte) {
	var prev [maxHeight]*node
	x := t.head
	h := int(t.height.Load())
	var after *node // the last node found to be behind k
	for level := h - 1; level >= 0; level-- {
		for {
			n := x.next[level].Load()
			if n == after || n == nil || base.Compare(n.key, k) >= 0 {
				after = n // often the same node as one level above
				break
			}
			x = n
		}
		prev[level] = x
	}
	nh := 1
	for nh < maxHeight && rand.Uint32()&3 == 0 {
		nh++
	}
	for level := h; level < nh; level++ {
		prev[level] = t.head
	}
	n := &node{key: k, value: value, next: make([]atomic.Pointer[node], nh)}
	for level := 0; level < nh; level++ {
		n.next[level].Store(prev[level].next[level].Load())
		prev[level].next[level].Store(n)
	}
	if nh > h {
		t.height.Store(int32(nh))
	}
	t.maxSeq = max(t.maxSeq, k.Seq)
	t.size.Add(int64(len(k.User) + len(value) + nodeOverhead))
	t.count.Add(1)
}

// Size estimates the memory in use.
func (t *Table) Size() int64 { return t.size.Load() }

// Len returns the number of versions.
func (t *Table) Len() int { return int(t.count.Load()) }

// MaxSeq returns the newest sequence number. It must not run next to Add.
func (t *Table) MaxSeq() uint64 { return t.maxSeq }

// seek returns the first node at or after k. It returns the node it compared
// with, and does not load the pointer again: by then the pointer may lead to a
// new node that sorts before k.
func (t *Table) seek(k base.Key) *node {
	x := t.head
	var after *node // the last node found to be at or behind k
	for level := int(t.height.Load()) - 1; level >= 0; level-- {
		for {
			n := x.next[level].Load()
			if n == after || n == nil || base.Compare(n.key, k) >= 0 {
				after = n
				break
			}
			x = n
		}
	}
	return after
}

// Get returns the newest version of a user key that is not newer than seq.
func (t *Table) Get(user []byte, seq uint64) (value []byte, kind base.Kind, ok bool) {
	n := t.seek(base.Key{User: user, Seq: seq})
	if n == nil || string(n.key.User) != string(user) {
		return nil, 0, false
	}
	return n.value, n.key.Kind, true
}

// Iter returns an iterator over all versions, including any added while it is
// in use.
func (t *Table) Iter() base.Iterator { return &iter{t: t} }

type iter struct {
	t *Table
	n *node
}

func (i *iter) First()            { i.n = i.t.head.next[0].Load() }
func (i *iter) SeekGE(k base.Key) { i.n = i.t.seek(k) }
func (i *iter) Next()             { i.n = i.n.next[0].Load() }
func (i *iter) Valid() bool       { return i.n != nil }
func (i *iter) Key() base.Key     { return i.n.key }
func (i *iter) Value() []byte     { return i.n.value }
func (i *iter) Err() error        { return nil }
func (i *iter) Close() error      { return nil }
