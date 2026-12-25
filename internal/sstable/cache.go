package sstable

import (
	"container/list"
	"sync"
	"sync/atomic"
)

// Cache keeps recently used data blocks in memory. It is split into shards so
// that readers on different cores rarely wait for each other. A nil Cache is
// valid and holds nothing.
type Cache struct {
	shards       [cacheShards]cacheShard
	hits, misses atomic.Uint64
}

const cacheShards = 16

type cacheKey struct{ file, off uint64 }

type cacheEntry struct {
	key  cacheKey
	data []byte
}

type cacheShard struct {
	mu       sync.Mutex
	capacity int64
	used     int64
	entries  map[cacheKey]*list.Element
	lru      list.List // most recently used first
}

// NewCache returns a cache for about capacity bytes, or nil if that is zero.
func NewCache(capacity int64) *Cache {
	if capacity <= 0 {
		return nil
	}
	c := &Cache{}
	for i := range c.shards {
		c.shards[i].capacity = max(1, capacity/cacheShards)
		c.shards[i].entries = map[cacheKey]*list.Element{}
	}
	return c
}

func (c *Cache) shard(k cacheKey) *cacheShard {
	h := (k.file*0x9E3779B97F4A7C15 ^ k.off) * 0xbf58476d1ce4e5b9
	return &c.shards[h>>60]
}

func (c *Cache) get(file, off uint64) []byte {
	if c == nil {
		return nil
	}
	k := cacheKey{file, off}
	s := c.shard(k)
	s.mu.Lock()
	e := s.entries[k]
	if e == nil {
		s.mu.Unlock()
		c.misses.Add(1)
		return nil
	}
	s.lru.MoveToFront(e)
	b := e.Value.(*cacheEntry).data
	s.mu.Unlock()
	c.hits.Add(1)
	return b
}

func (c *Cache) put(file, off uint64, b []byte) {
	if c == nil {
		return
	}
	k := cacheKey{file, off}
	s := c.shard(k)
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.entries[k] != nil || int64(len(b)) > s.capacity {
		return
	}
	s.entries[k] = s.lru.PushFront(&cacheEntry{k, b})
	s.used += int64(len(b))
	for s.used > s.capacity {
		old := s.lru.Remove(s.lru.Back()).(*cacheEntry)
		delete(s.entries, old.key)
		s.used -= int64(len(old.data))
	}
}

// Stats returns how many lookups were answered from memory and how many not.
func (c *Cache) Stats() (hits, misses uint64) {
	if c == nil {
		return 0, 0
	}
	return c.hits.Load(), c.misses.Load()
}
