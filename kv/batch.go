package kv

import (
	"encoding/binary"
	"errors"

	"github.com/nguyenhoang041106/kv-store/internal/base"
)

var (
	// ErrTooLarge means a key, value or batch exceeds its limit.
	ErrTooLarge = errors.New("kv: key, value or batch too large")
	errUsed     = errors.New("kv: batch was already applied")
)

const batchHeader = 12

// Batch collects writes that take effect together: after a crash either all of
// them are there or none. Later writes to the same key win.
//
// The encoded form is what goes into the log: the sequence number of the first
// write (8 bytes), the number of writes (4 bytes), then for each write its kind
// (1 byte), the key and, if the kind is Set, the value, both with a varint
// length in front.
type Batch struct {
	rep  []byte
	n    uint32
	err  error
	used bool
}

func (b *Batch) add(kind base.Kind, key, value []byte) {
	if b.rep == nil {
		b.rep = make([]byte, batchHeader, batchHeader+len(key)+len(value)+12)
	}
	if len(key) > MaxKeySize || len(value) > MaxValueSize ||
		len(b.rep)+len(key)+len(value)+16 > MaxBatchSize {
		b.err = ErrTooLarge
		return
	}
	b.rep = append(b.rep, byte(kind))
	b.rep = binary.AppendUvarint(b.rep, uint64(len(key)))
	b.rep = append(b.rep, key...)
	if kind == base.Set {
		b.rep = binary.AppendUvarint(b.rep, uint64(len(value)))
		b.rep = append(b.rep, value...)
	}
	b.n++
}

// Put sets key to value. Both are copied.
func (b *Batch) Put(key, value []byte) { b.add(base.Set, key, value) }

// Delete removes key.
func (b *Batch) Delete(key []byte) { b.add(base.Delete, key, nil) }

// Len returns the number of writes.
func (b *Batch) Len() int { return int(b.n) }

// decodeBatch calls fn for every write in an encoded batch. The slices alias rep.
func decodeBatch(rep []byte, fn func(k base.Key, value []byte)) (first uint64, n uint32, err error) {
	if len(rep) < batchHeader {
		return 0, 0, base.Corruptf("short batch")
	}
	first = binary.LittleEndian.Uint64(rep)
	n = binary.LittleEndian.Uint32(rep[8:])
	rest := rep[batchHeader:]
	str := func() ([]byte, bool) {
		l, w := binary.Uvarint(rest)
		if w <= 0 || l > uint64(len(rest)-w) {
			return nil, false
		}
		s := rest[w : w+int(l) : w+int(l)]
		rest = rest[w+int(l):]
		return s, true
	}
	for i := uint32(0); i < n; i++ {
		if len(rest) == 0 || rest[0] > byte(base.Set) {
			return 0, 0, base.Corruptf("bad batch entry %d", i)
		}
		k := base.Key{Seq: first + uint64(i), Kind: base.Kind(rest[0])}
		rest = rest[1:]
		var ok bool
		var v []byte
		if k.User, ok = str(); ok && k.Kind == base.Set {
			v, ok = str()
		}
		if !ok {
			return 0, 0, base.Corruptf("bad batch entry %d", i)
		}
		fn(k, v)
	}
	if len(rest) != 0 {
		return 0, 0, base.Corruptf("%d bytes behind the batch", len(rest))
	}
	return first, n, nil
}
