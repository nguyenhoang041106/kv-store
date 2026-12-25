package sstable

import (
	"encoding/binary"
	"errors"

	"github.com/nguyenhoang041106/kv-store/internal/base"
	"github.com/nguyenhoang041106/kv-store/internal/vfs"
)

// Info describes a finished table.
type Info struct {
	Size     int64
	Entries  int
	Deletes  int
	Old      int    // versions with a newer version of the same key before them
	Smallest []byte // user keys
	Largest  []byte
}

// Writer builds a table file. Versions must be added in order.
type Writer struct {
	f         vfs.File
	blockSize int
	buf       []byte
	off       uint64
	block     blockBuilder
	index     blockBuilder
	keyBuf    []byte
	last      base.Key
	hashes    []uint64
	info      Info
	err       error
}

// NewWriter writes a table to f. blockSize 0 means DefaultBlockSize.
func NewWriter(f vfs.File, blockSize int) *Writer {
	if blockSize <= 0 {
		blockSize = DefaultBlockSize
	}
	return &Writer{f: f, blockSize: blockSize}
}

// Size estimates the size of the file so far.
func (w *Writer) Size() int64 { return int64(w.off) + int64(w.block.size()) }

// Entries returns the number of versions added.
func (w *Writer) Entries() int { return w.info.Entries }

// Add appends one version.
func (w *Writer) Add(k base.Key, value []byte) error {
	if w.err != nil {
		return w.err
	}
	newUser := w.info.Entries == 0 || string(w.last.User) != string(k.User)
	if w.info.Entries > 0 && base.Compare(w.last, k) >= 0 {
		w.err = errors.New("sstable: keys added out of order")
		return w.err
	}
	if newUser {
		w.hashes = append(w.hashes, bloomHash(k.User))
	} else {
		w.info.Old++
	}
	if w.info.Entries == 0 {
		w.info.Smallest = append([]byte(nil), k.User...)
	}
	w.last.User = append(w.last.User[:0], k.User...)
	w.last.Seq, w.last.Kind = k.Seq, k.Kind
	w.keyBuf = base.AppendKey(w.keyBuf[:0], k)
	w.block.add(w.keyBuf, value)
	w.info.Entries++
	if k.Kind == base.Delete {
		w.info.Deletes++
	}
	if w.block.size() >= w.blockSize {
		w.finishBlock()
	}
	return w.err
}

func (w *Writer) finishBlock() {
	h := w.writeBlock(w.block.finish())
	w.block.reset()
	var v [2 * binary.MaxVarintLen64]byte
	n := binary.PutUvarint(v[:], h.off)
	n += binary.PutUvarint(v[n:], h.len)
	w.index.add(base.AppendKey(nil, w.last), v[:n]) // the last key of the block
}

func (w *Writer) writeBlock(b []byte) handle {
	h := handle{w.off, uint64(len(b))}
	w.buf = append(w.buf, b...)
	w.buf = binary.LittleEndian.AppendUint32(w.buf, blockSum(h.off, b))
	w.off += h.len + blockCRC
	if len(w.buf) >= 256<<10 {
		w.flush()
	}
	return h
}

func (w *Writer) flush() {
	if w.err == nil && len(w.buf) > 0 {
		_, w.err = w.f.Write(w.buf)
	}
	w.buf = w.buf[:0]
}

// Finish writes the index and footer and syncs the file. The caller still has
// to sync the directory and close the file.
func (w *Writer) Finish() (Info, error) {
	if w.info.Entries == 0 && w.err == nil {
		w.err = errors.New("sstable: empty table")
	}
	if w.err != nil {
		return Info{}, w.err
	}
	if w.block.n > 0 {
		w.finishBlock()
	}
	filter := w.writeBlock(buildBloom(w.hashes))
	index := w.writeBlock(w.index.finish())
	footer := make([]byte, 0, footerLen)
	for _, v := range []uint64{filter.off, filter.len, index.off, index.len, uint64(w.info.Entries), uint64(w.info.Deletes)} {
		footer = binary.LittleEndian.AppendUint64(footer, v)
	}
	footer = append(footer, 0, 0, 0, 0)
	footer = binary.LittleEndian.AppendUint32(footer, blockSum(w.off, footer))
	footer = append(footer, magic...)
	w.buf = append(w.buf, footer...)
	w.off += footerLen
	w.flush()
	if w.err == nil {
		w.err = w.f.Sync()
	}
	w.info.Size = int64(w.off)
	w.info.Largest = append([]byte(nil), w.last.User...)
	return w.info, w.err
}
