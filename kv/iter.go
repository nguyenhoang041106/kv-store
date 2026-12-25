package kv

import (
	"bytes"
	"container/heap"

	"github.com/nguyenhoang041106/kv-store/internal/base"
)

// mergeIter merges sorted iterators into one.
type mergeIter struct {
	all  []base.Iterator
	heap iterHeap
	err  error
}

type iterHeap []base.Iterator

func (h iterHeap) Len() int           { return len(h) }
func (h iterHeap) Less(i, j int) bool { return base.Compare(h[i].Key(), h[j].Key()) < 0 }
func (h iterHeap) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }
func (h *iterHeap) Push(x any)        { *h = append(*h, x.(base.Iterator)) }
func (h *iterHeap) Pop() any {
	x := (*h)[len(*h)-1]
	*h = (*h)[:len(*h)-1]
	return x
}

func (m *mergeIter) position(move func(base.Iterator)) {
	m.heap, m.err = m.heap[:0], nil
	for _, i := range m.all {
		move(i)
		if i.Valid() {
			m.heap = append(m.heap, i)
		} else if err := i.Err(); err != nil {
			m.err = err
		}
	}
	heap.Init(&m.heap)
}

func (m *mergeIter) First()            { m.position(base.Iterator.First) }
func (m *mergeIter) SeekGE(k base.Key) { m.position(func(i base.Iterator) { i.SeekGE(k) }) }

func (m *mergeIter) Next() {
	i := m.heap[0]
	i.Next()
	if i.Valid() {
		heap.Fix(&m.heap, 0)
		return
	}
	if err := i.Err(); err != nil {
		m.err = err
	}
	heap.Pop(&m.heap)
}

func (m *mergeIter) Valid() bool   { return m.err == nil && len(m.heap) > 0 }
func (m *mergeIter) Key() base.Key { return m.heap[0].Key() }
func (m *mergeIter) Value() []byte { return m.heap[0].Value() }
func (m *mergeIter) Err() error    { return m.err }
func (m *mergeIter) Close() error  { return nil }

// levelIter walks over the tables of one level that do not overlap, and opens
// each only when it is reached.
type levelIter struct {
	tables []*table
	fill   bool
	n      int
	cur    base.Iterator
}

func (l *levelIter) open(n int) bool {
	l.n, l.cur = n, nil
	if n >= len(l.tables) {
		return false
	}
	l.cur = l.tables[n].r.Iter(l.fill)
	return true
}

func (l *levelIter) skipEnds() {
	for l.cur != nil && !l.cur.Valid() && l.cur.Err() == nil {
		if l.open(l.n + 1) {
			l.cur.First()
		}
	}
}

func (l *levelIter) First() {
	if l.open(0) {
		l.cur.First()
		l.skipEnds()
	}
}

func (l *levelIter) SeekGE(k base.Key) {
	n := 0
	for n < len(l.tables) && bytes.Compare(l.tables[n].Largest, k.User) < 0 {
		n++
	}
	if l.open(n) {
		l.cur.SeekGE(k)
		l.skipEnds()
	}
}

func (l *levelIter) Next() {
	l.cur.Next()
	l.skipEnds()
}

func (l *levelIter) Valid() bool   { return l.cur != nil && l.cur.Valid() }
func (l *levelIter) Key() base.Key { return l.cur.Key() }
func (l *levelIter) Value() []byte { return l.cur.Value() }
func (l *levelIter) Close() error  { return nil }
func (l *levelIter) Err() error {
	if l.cur == nil {
		return nil
	}
	return l.cur.Err()
}

func (s *state) iter() *mergeIter {
	m := &mergeIter{all: []base.Iterator{s.mem.Iter()}}
	for _, t := range s.imm {
		m.all = append(m.all, t.Iter())
	}
	for _, t := range s.levels[0] {
		m.all = append(m.all, t.r.Iter(true))
	}
	for _, l := range s.levels[1:] {
		if len(l) > 0 {
			m.all = append(m.all, &levelIter{tables: l, fill: true})
		}
	}
	return m
}

// Iterator walks over the keys of a range in order, as they were when it was
// created. It must be closed, and must not be used by two goroutines at once.
//
//	it := db.Scan([]byte("a"), []byte("b"))
//	defer it.Close()
//	for it.Next() {
//		use(it.Key(), it.Value())
//	}
//	return it.Err()
type Iterator struct {
	s       *state
	m       *mergeIter
	seq     uint64
	start   []byte
	end     []byte
	bounded bool
	begun   bool
	valid   bool
	key     []byte
	err     error
}

func newIterator(s *state, seq uint64, start, end []byte) *Iterator {
	return &Iterator{
		s: s, m: s.iter(), seq: seq,
		start: bytes.Clone(start), end: bytes.Clone(end), bounded: end != nil,
	}
}

// Next moves to the next key. It returns false at the end or after an error.
func (i *Iterator) Next() bool {
	if i.err != nil || i.s == nil || (i.begun && !i.valid) {
		return false
	}
	if !i.begun {
		i.begun = true
		i.m.SeekGE(base.Key{User: i.start, Seq: base.MaxSeq})
	} else {
		i.skip(i.key)
	}
	i.valid = false
	for i.m.Valid() {
		k := i.m.Key()
		if i.bounded && bytes.Compare(k.User, i.end) >= 0 {
			return false
		}
		if k.Seq > i.seq { // written after this iterator was created
			i.m.Next()
			continue
		}
		i.key = append(i.key[:0], k.User...)
		if k.Kind == base.Set {
			i.valid = true
			return true
		}
		i.skip(i.key)
	}
	i.err = i.m.Err()
	return false
}

// skip moves past all versions of a user key.
func (i *Iterator) skip(user []byte) {
	for i.m.Valid() && bytes.Equal(i.m.Key().User, user) {
		i.m.Next()
	}
}

// Key returns the current key. It is valid until the next call of Next.
func (i *Iterator) Key() []byte { return i.key }

// Value returns the current value. It is valid until the next call of Next and
// must not be changed.
func (i *Iterator) Value() []byte { return i.m.Value() }

// Err returns the error that ended the iteration, if any.
func (i *Iterator) Err() error { return i.err }

// Close releases the files the iterator holds.
func (i *Iterator) Close() error {
	if i.s != nil {
		i.s.unref()
		i.s = nil
	}
	return i.err
}
