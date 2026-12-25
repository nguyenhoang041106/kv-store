package sstable

import (
	"encoding/binary"
	"fmt"
	"io"

	"github.com/nguyenhoang041106/kv-store/internal/base"
	"github.com/nguyenhoang041106/kv-store/internal/vfs"
)

// Reader reads a table file. It may be used by many goroutines at once.
type Reader struct {
	f       vfs.File
	num     uint64
	cache   *Cache
	index   []byte
	filter  []byte
	size    int64
	dataEnd uint64
	entries int
	deletes int
}

// Open reads the index and filter of a table into memory. The reader owns f
// if there is no error. cache may be nil.
func Open(f vfs.File, num uint64, cache *Cache) (*Reader, error) {
	r := &Reader{f: f, num: num, cache: cache}
	if err := r.open(); err != nil {
		return nil, fmt.Errorf("%06d.sst: %w", num, err)
	}
	return r, nil
}

func (r *Reader) open() error {
	size, err := r.f.Size()
	if err != nil {
		return err
	}
	r.size = size
	if size < footerLen {
		return base.Corruptf("file of %d bytes is too short", size)
	}
	var ft [footerLen]byte
	if err := readFull(r.f, ft[:], size-footerLen); err != nil {
		return err
	}
	if string(ft[56:]) != magic {
		return base.Corruptf("not a table file")
	}
	if binary.LittleEndian.Uint32(ft[52:]) != blockSum(uint64(size-footerLen), ft[:52]) {
		return base.Corruptf("bad footer checksum")
	}
	u := func(i int) uint64 { return binary.LittleEndian.Uint64(ft[8*i:]) }
	filter, index := handle{u(0), u(1)}, handle{u(2), u(3)}
	r.entries, r.deletes = int(u(4)), int(u(5))
	r.dataEnd = filter.off
	if r.filter, err = r.readBlock(filter); err != nil {
		return err
	}
	r.index, err = r.readBlock(index)
	return err
}

func readFull(f io.ReaderAt, b []byte, off int64) error {
	n, err := f.ReadAt(b, off)
	if n == len(b) {
		return nil
	}
	if err == io.EOF {
		return base.Corruptf("file ends at %d", off+int64(n))
	}
	return err
}

func (r *Reader) readBlock(h handle) ([]byte, error) {
	if h.len > uint64(r.size) || h.off > uint64(r.size)-h.len {
		return nil, base.Corruptf("block at %d with %d bytes is outside the file", h.off, h.len)
	}
	b := make([]byte, h.len+blockCRC)
	if err := readFull(r.f, b, int64(h.off)); err != nil {
		return nil, err
	}
	b, sum := b[:h.len:h.len], binary.LittleEndian.Uint32(b[h.len:])
	if blockSum(h.off, b) != sum {
		return nil, base.Corruptf("bad checksum of the block at %d", h.off)
	}
	return b, nil
}

func (r *Reader) dataBlock(h handle, fill bool) ([]byte, error) {
	if b := r.cache.get(r.num, h.off); b != nil {
		return b, nil
	}
	b, err := r.readBlock(h)
	if err == nil && fill {
		r.cache.put(r.num, h.off, b)
	}
	return b, err
}

// Entries returns the number of versions in the table.
func (r *Reader) Entries() int { return r.entries }

// Close closes the file. Its cached blocks are pushed out by newer ones; file
// numbers are never used twice, so they cannot be mistaken for another file.
func (r *Reader) Close() error {
	return r.f.Close()
}

// MayContain reports false if the table certainly has no version of a user key.
func (r *Reader) MayContain(user []byte) bool { return bloomMayContain(r.filter, bloomHash(user)) }

// Get returns the newest version of a user key that is not newer than seq.
func (r *Reader) Get(user []byte, seq uint64) (value []byte, kind base.Kind, ok bool, err error) {
	it := r.Iter(true)
	it.SeekGE(base.Key{User: user, Seq: seq})
	if !it.Valid() {
		return nil, 0, false, it.Err()
	}
	k := it.Key()
	if string(k.User) != string(user) {
		return nil, 0, false, nil
	}
	return it.Value(), k.Kind, true, nil
}

// Iter returns an iterator. With fill set, the blocks it reads go into the
// cache; compaction leaves it off so as not to push out what readers use.
func (r *Reader) Iter(fill bool) base.Iterator {
	it := &iter{r: r, fill: fill}
	it.idx.init(r.index)
	return it
}

type iter struct {
	r    *Reader
	fill bool
	idx  blockIter
	blk  blockIter
	err  error
}

// load reads the block that the index points to.
func (i *iter) load() bool {
	i.blk.valid = false
	if !i.idx.valid {
		i.err = i.idx.err
		return false
	}
	off, n := binary.Uvarint(i.idx.val)
	if n <= 0 {
		i.err = base.Corruptf("bad index entry")
		return false
	}
	length, m := binary.Uvarint(i.idx.val[n:])
	if m <= 0 || n+m != len(i.idx.val) {
		i.err = base.Corruptf("bad index entry")
		return false
	}
	b, err := i.r.dataBlock(handle{off, length}, i.fill)
	if err != nil {
		i.err = fmt.Errorf("%06d.sst: %w", i.r.num, err)
		return false
	}
	i.blk.init(b)
	return true
}

// settle moves on to the next block for as long as the current one is used up.
func (i *iter) settle() {
	for !i.blk.valid {
		if i.blk.err != nil {
			i.err = fmt.Errorf("%06d.sst: %w", i.r.num, i.blk.err)
			return
		}
		i.idx.step()
		if !i.load() {
			return
		}
		i.blk.first()
	}
}

func (i *iter) First() {
	i.err = nil
	i.idx.first()
	if i.load() {
		i.blk.first()
		i.settle()
	}
}

func (i *iter) SeekGE(k base.Key) {
	i.err = nil
	i.idx.seekGE(k) // the first block whose last key is not before k
	if i.load() {
		i.blk.seekGE(k)
		i.settle()
	}
}

func (i *iter) Next() {
	i.blk.step()
	i.settle()
}

func (i *iter) Valid() bool   { return i.err == nil && i.blk.valid }
func (i *iter) Key() base.Key { return i.blk.key }
func (i *iter) Value() []byte { return i.blk.val }
func (i *iter) Err() error    { return i.err }
func (i *iter) Close() error  { return nil }

// Check reads the whole table and verifies checksums, order, the filter, the
// entry count and that the blocks cover the file without gaps.
func (r *Reader) Check() error {
	var idx blockIter
	var last base.Key
	var next uint64
	n, deletes := 0, 0
	idx.init(r.index)
	for idx.first(); idx.valid; idx.step() {
		off, a := binary.Uvarint(idx.val)
		length, b := binary.Uvarint(idx.val[max(a, 0):])
		if a <= 0 || b <= 0 || off != next {
			return base.Corruptf("%06d.sst: bad index entry for %v", r.num, idx.key)
		}
		next = off + length + blockCRC
		data, err := r.readBlock(handle{off, length})
		if err != nil {
			return fmt.Errorf("%06d.sst: %w", r.num, err)
		}
		var blk blockIter
		blk.init(data)
		for blk.first(); blk.valid; blk.step() {
			if n > 0 && base.Compare(last, blk.key) >= 0 {
				return base.Corruptf("%06d.sst: %v after %v", r.num, blk.key, last)
			}
			if !r.MayContain(blk.key.User) {
				return base.Corruptf("%06d.sst: filter misses %v", r.num, blk.key)
			}
			last = blk.key.Clone()
			n++
			if blk.key.Kind == base.Delete {
				deletes++
			}
		}
		if blk.err != nil {
			return fmt.Errorf("%06d.sst: %w", r.num, blk.err)
		}
		if base.Compare(last, idx.key) != 0 {
			return base.Corruptf("%06d.sst: block ends with %v, index says %v", r.num, last, idx.key)
		}
	}
	if idx.err != nil {
		return fmt.Errorf("%06d.sst: %w", r.num, idx.err)
	}
	if n != r.entries || deletes != r.deletes || next != r.dataEnd {
		return base.Corruptf("%06d.sst: %d entries, footer says %d", r.num, n, r.entries)
	}
	return nil
}
