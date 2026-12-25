// Package base holds the types shared by the parts of the storage engine.
package base

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
)

// ErrCorrupt is wrapped by every error that means stored bytes are not what
// was written.
var ErrCorrupt = errors.New("corrupt data")

// Corruptf returns an error that wraps ErrCorrupt.
func Corruptf(format string, args ...any) error {
	return fmt.Errorf("%w: %s", ErrCorrupt, fmt.Sprintf(format, args...))
}

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

// CRC extends a CRC-32C checksum with p. Start with 0.
func CRC(sum uint32, p []byte) uint32 { return crc32.Update(sum, castagnoli, p) }

// Kind says what a version of a key holds.
type Kind uint8

const (
	// Delete marks the key as removed.
	Delete Kind = 0
	// Set gives the key a value.
	Set Kind = 1
)

// Key is one version of a user key. A higher Seq is newer.
type Key struct {
	User []byte
	Seq  uint64
	Kind Kind
}

// MaxSeq is the highest sequence number a key can carry.
const MaxSeq = 1<<56 - 1

// Compare orders by user key, then newest first.
func Compare(a, b Key) int {
	if c := bytes.Compare(a.User, b.User); c != 0 {
		return c
	}
	switch {
	case a.Seq > b.Seq:
		return -1
	case a.Seq < b.Seq:
		return 1
	}
	return 0
}

// Clone copies the key's bytes.
func (k Key) Clone() Key {
	k.User = append([]byte(nil), k.User...)
	return k
}

func (k Key) String() string { return fmt.Sprintf("%q@%d", k.User, k.Seq) }

// TrailerLen is the size of the sequence number and kind behind a stored key.
const TrailerLen = 8

// AppendKey appends the stored form of k: the user key, then eight bytes with
// the kind in the lowest byte and the sequence number above it.
func AppendKey(dst []byte, k Key) []byte {
	dst = append(dst, k.User...)
	return binary.LittleEndian.AppendUint64(dst, k.Seq<<8|uint64(k.Kind))
}

// DecodeKey splits a stored key. The result aliases b.
func DecodeKey(b []byte) (Key, bool) {
	n := len(b) - TrailerLen
	if n < 0 {
		return Key{}, false
	}
	t := binary.LittleEndian.Uint64(b[n:])
	k := Key{User: b[:n:n], Seq: t >> 8, Kind: Kind(t)}
	return k, k.Kind <= Set
}

// Iterator walks over key versions in Compare order.
//
// Key and Value stay valid until the next call that moves the iterator.
type Iterator interface {
	First()
	// SeekGE moves to the first version at or after k.
	SeekGE(k Key)
	Next()
	Valid() bool
	Key() Key
	Value() []byte
	// Err reports why Valid turned false, or nil at the end.
	Err() error
	Close() error
}
