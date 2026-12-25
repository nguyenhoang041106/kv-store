// Package sstable reads and writes table files: sorted, immutable files of key
// versions. docs/format.md describes the layout.
package sstable

import (
	"encoding/binary"
	"fmt"
	"path/filepath"

	"github.com/nguyenhoang041106/kv-store/internal/base"
)

const (
	magic      = "KVSST\x00\x00\x01"
	footerLen  = 64
	blockCRC   = 4
	restartGap = 16

	// DefaultBlockSize is the size a data block is filled to.
	DefaultBlockSize = 4096
	bitsPerKey       = 10
	bloomProbes      = 7
)

// FileName returns the path of a table file.
func FileName(dir string, num uint64) string {
	return filepath.Join(dir, fmt.Sprintf("%06d.sst", num))
}

type handle struct{ off, len uint64 }

// blockSum covers the position of a block as well as its bytes, so that a
// block that ends up in the wrong place is noticed.
func blockSum(off uint64, b []byte) uint32 {
	var o [8]byte
	binary.LittleEndian.PutUint64(o[:], off)
	return base.CRC(base.CRC(0, o[:]), b)
}

// blockBuilder builds a block of sorted entries. Keys share their prefix with
// the previous key except at restart points, where the full key is stored so
// that a reader can start there.
type blockBuilder struct {
	buf      []byte
	restarts []uint32
	last     []byte
	n        int
}

func (b *blockBuilder) add(key, value []byte) {
	shared := 0
	if b.n%restartGap == 0 {
		b.restarts = append(b.restarts, uint32(len(b.buf)))
	} else {
		for shared < len(key) && shared < len(b.last) && key[shared] == b.last[shared] {
			shared++
		}
	}
	b.buf = binary.AppendUvarint(b.buf, uint64(shared))
	b.buf = binary.AppendUvarint(b.buf, uint64(len(key)-shared))
	b.buf = binary.AppendUvarint(b.buf, uint64(len(value)))
	b.buf = append(b.buf, key[shared:]...)
	b.buf = append(b.buf, value...)
	b.last = append(b.last[:0], key...)
	b.n++
}

func (b *blockBuilder) size() int { return len(b.buf) + 4*len(b.restarts) + 4 }

func (b *blockBuilder) finish() []byte {
	for _, r := range b.restarts {
		b.buf = binary.LittleEndian.AppendUint32(b.buf, r)
	}
	b.buf = binary.LittleEndian.AppendUint32(b.buf, uint32(len(b.restarts)))
	return b.buf
}

func (b *blockBuilder) reset() {
	b.buf, b.restarts, b.last, b.n = b.buf[:0], b.restarts[:0], b.last[:0], 0
}

// blockIter reads the entries of one block.
type blockIter struct {
	data     []byte // entries only
	restarts []byte
	n        int // number of restart points
	next     int // offset of the entry after the current one
	raw      []byte
	key      base.Key
	val      []byte
	valid    bool
	err      error
}

func (i *blockIter) init(b []byte) {
	*i = blockIter{raw: i.raw[:0]}
	if len(b) < 4 {
		i.err = base.Corruptf("short block")
		return
	}
	n := int(binary.LittleEndian.Uint32(b[len(b)-4:]))
	end := len(b) - 4 - 4*n
	if n < 1 || n > len(b)/4 || end < 0 {
		i.err = base.Corruptf("bad restart count %d", n)
		return
	}
	i.data, i.restarts, i.n = b[:end], b[end:len(b)-4], n
}

func (i *blockIter) restart(n int) int {
	return int(binary.LittleEndian.Uint32(i.restarts[4*n:]))
}

func (i *blockIter) fail(what string) {
	i.valid, i.err = false, base.Corruptf("block entry at %d: %s", i.next, what)
}

// step decodes the entry at i.next.
func (i *blockIter) step() {
	if i.err != nil || i.next >= len(i.data) {
		i.valid = false
		return
	}
	b := i.data[i.next:]
	var f [3]uint64
	p := 0
	for j := range f {
		v, n := binary.Uvarint(b[p:])
		if n <= 0 {
			i.fail("bad length")
			return
		}
		f[j] = v
		p += n
	}
	rest := uint64(len(b) - p)
	if f[0] > uint64(len(i.raw)) || f[1] > rest || f[2] > rest-f[1] {
		i.fail("length out of range")
		return
	}
	i.raw = append(i.raw[:f[0]], b[p:p+int(f[1])]...)
	p += int(f[1])
	i.val = b[p : p+int(f[2]) : p+int(f[2])]
	k, ok := base.DecodeKey(i.raw)
	if !ok {
		i.fail("bad key")
		return
	}
	i.key = k
	i.next += p + int(f[2])
	i.valid = true
}

func (i *blockIter) first() {
	i.next, i.raw = 0, i.raw[:0]
	i.step()
}

// seekGE finds the last restart point before k by binary search and reads on
// from there.
func (i *blockIter) seekGE(k base.Key) {
	lo, hi := 0, i.n // the wanted restart point is in [lo, hi)
	for hi-lo > 1 && i.err == nil {
		mid := (lo + hi) / 2
		i.next, i.raw = i.restart(mid), i.raw[:0]
		i.step()
		if i.valid && base.Compare(i.key, k) < 0 {
			lo = mid
		} else {
			hi = mid
		}
	}
	if i.err != nil {
		i.valid = false
		return
	}
	i.next, i.raw = i.restart(lo), i.raw[:0]
	for i.step(); i.valid && base.Compare(i.key, k) < 0; {
		i.step()
	}
}

// bloomHash is FNV-1a followed by a finaliser that spreads the bits.
func bloomHash(key []byte) uint64 {
	h := uint64(14695981039346656037)
	for _, c := range key {
		h ^= uint64(c)
		h *= 1099511628211
	}
	h ^= h >> 30
	h *= 0xbf58476d1ce4e5b9
	h ^= h >> 27
	h *= 0x94d049bb133111eb
	return h ^ h>>31
}

func buildBloom(hashes []uint64) []byte {
	bits := max(64, uint64(len(hashes))*bitsPerKey)
	b := make([]byte, (bits+7)/8)
	bits = uint64(len(b)) * 8
	for _, h := range hashes {
		delta := h>>33 | h<<31
		for i := 0; i < bloomProbes; i++ {
			b[h%bits/8] |= 1 << (h % bits % 8)
			h += delta
		}
	}
	return b
}

func bloomMayContain(b []byte, h uint64) bool {
	bits := uint64(len(b)) * 8
	if bits == 0 {
		return true
	}
	delta := h>>33 | h<<31
	for i := 0; i < bloomProbes; i++ {
		if b[h%bits/8]&(1<<(h%bits%8)) == 0 {
			return false
		}
		h += delta
	}
	return true
}
