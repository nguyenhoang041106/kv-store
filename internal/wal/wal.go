// Package wal is the write-ahead log.
//
// A log file is a header followed by records. Every record carries two
// checksums and one unusual field: the offset up to which the file was already
// known to be on stable storage when the record was written. That field is what
// lets recovery tell two kinds of damage apart:
//
//   - a torn tail. The machine stopped while the last records were being
//     written. Nobody was told that they are safe, so they can be dropped.
//   - corruption. A record that had been synced is unreadable. Data that was
//     promised is gone and the database must say so instead of starting without
//     it.
//
// A bad record followed by a good one that says "everything up to here was
// synced", with "here" beyond the bad record, is corruption. Otherwise the bad
// record is taken for the torn tail. So damage to the records of the last sync
// cannot be told from a torn write, unless the log was closed properly.
package wal

import (
	"bytes"
	"crypto/rand"
	"encoding/binary"
	"fmt"
	"path/filepath"
	"sync"

	"github.com/nguyenhoang041106/kv-store/internal/base"
	"github.com/nguyenhoang041106/kv-store/internal/vfs"
)

const (
	fileMagic   = "KVWAL\x00\x00\x01"
	fileHeader  = 32
	recordMagic = 0x4C41574B // "KWAL" in the file
	recHeader   = 28

	kindData  = 1
	kindClose = 2

	// MaxRecord is the largest payload a record can hold.
	MaxRecord = 1 << 30
)

// FileName returns the path of a log file.
func FileName(dir string, num uint64) string {
	return filepath.Join(dir, fmt.Sprintf("%06d.wal", num))
}

// Writer appends records to one log file. It is safe for concurrent use.
//
// Append only copies into memory. Flush hands the bytes to the operating
// system, Sync also waits until they are on stable storage. Append never waits
// for the disk, which is what makes group commit work: while one sync is under
// way, the records of other writers collect in the buffer and go out together
// with the next one.
type Writer struct {
	f    vfs.File
	salt uint32

	io sync.Mutex // held while writing to the file; taken before mu

	mu     sync.Mutex
	buf    []byte
	spare  []byte
	end    int64  // offset behind the last appended record
	tag    uint64 // tag of the last appended record
	synced int64  // offset known to be on stable storage
	failed error  // the first error; nothing works after it
}

// Create makes a new log file. When it returns, the file and its name are on
// stable storage.
func Create(fs vfs.FS, dir string, num uint64) (*Writer, error) {
	f, err := fs.Create(FileName(dir, num))
	if err != nil {
		return nil, err
	}
	h := make([]byte, 0, fileHeader)
	h = append(h, fileMagic...)
	h = binary.LittleEndian.AppendUint64(h, num)
	// The salt goes into every checksum of the file. Bytes that only look like a
	// record, for example a copy of a log stored as a value, do not pass.
	var salt [8]byte
	if _, err := rand.Read(salt[:]); err != nil {
		f.Close()
		return nil, err
	}
	h = append(h, salt[:]...)
	h = binary.LittleEndian.AppendUint32(h, base.CRC(0, h))
	h = append(h, 0, 0, 0, 0)
	w := &Writer{f: f, salt: base.CRC(0, salt[:]), end: fileHeader, synced: fileHeader}
	_, err = f.Write(h)
	if err == nil {
		err = f.Sync()
	}
	if err == nil {
		err = fs.SyncDir(dir)
	}
	if err != nil {
		f.Close()
		return nil, err
	}
	return w, nil
}

func headerCRC(salt uint32, off int64, h []byte) uint32 {
	var o [8]byte
	binary.LittleEndian.PutUint64(o[:], uint64(off))
	return base.CRC(base.CRC(salt, o[:]), h[8:recHeader])
}

func (w *Writer) append(kind byte, payload []byte) {
	var h [recHeader]byte
	binary.LittleEndian.PutUint32(h[0:], recordMagic)
	binary.LittleEndian.PutUint32(h[8:], uint32(len(payload)))
	binary.LittleEndian.PutUint32(h[12:], base.CRC(w.salt, payload))
	binary.LittleEndian.PutUint64(h[16:], uint64(w.synced))
	h[24] = kind
	binary.LittleEndian.PutUint32(h[4:], headerCRC(w.salt, w.end, h[:]))
	w.buf = append(append(w.buf, h[:]...), payload...)
	w.end += recHeader + int64(len(payload))
}

// Append adds a record. tag is remembered and returned by the Flush or Sync
// that covers the record.
func (w *Writer) Append(payload []byte, tag uint64) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.append(kindData, payload)
	w.tag = tag
}

// Size returns the length of the log including what is still in memory.
func (w *Writer) Size() int64 {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.end
}

// Flush writes everything appended so far to the file and returns the tag of
// the last record written.
func (w *Writer) Flush() (tag uint64, err error) {
	tag, _, err = w.flush()
	return tag, err
}

func (w *Writer) flush() (tag uint64, end int64, err error) {
	w.io.Lock()
	defer w.io.Unlock()

	w.mu.Lock()
	out := w.buf
	w.buf, w.spare = w.spare[:0], nil
	tag, end, err = w.tag, w.end, w.failed
	w.mu.Unlock()
	if err != nil {
		return 0, 0, err
	}

	if len(out) == 0 {
		return tag, end, nil
	}
	if _, err := w.f.Write(out); err != nil {
		return 0, 0, w.fail(err)
	}
	if cap(out) <= 1<<20 { // keep the buffer unless a large record blew it up
		w.mu.Lock()
		w.spare = out[:0]
		w.mu.Unlock()
	}
	return tag, end, nil
}

// fail remembers the first error. Every later Flush and Sync returns it, also
// one that is already waiting. After a failed write, records are missing from the
// file; after a failed sync, the operating system may have thrown data away, and
// a second sync would report success for data that is gone.
func (w *Writer) fail(err error) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.failed == nil {
		w.failed = err
	}
	return w.failed
}

// Sync flushes, waits for stable storage, and returns the tag of the last
// record that is now safe.
func (w *Writer) Sync() (tag uint64, err error) {
	tag, end, err := w.flush()
	if err != nil {
		return 0, err
	}
	if err := w.f.Sync(); err != nil {
		return 0, w.fail(err)
	}
	w.mu.Lock()
	w.synced = max(w.synced, end)
	w.mu.Unlock()
	return tag, nil
}

// Close syncs, marks the log as closed properly, and closes the file. After
// the mark, damage to any record is recognised as corruption.
func (w *Writer) Close() error {
	w.mu.Lock()
	dirty := w.synced < w.end
	w.mu.Unlock()
	if dirty {
		if _, err := w.Sync(); err != nil {
			w.f.Close()
			return err
		}
	}
	w.mu.Lock()
	w.append(kindClose, nil)
	w.mu.Unlock()
	if _, err := w.Sync(); err != nil {
		w.f.Close()
		return err
	}
	return w.f.Close()
}

// Abandon closes the file without writing anything more.
func (w *Writer) Abandon() { w.f.Close() }

// Tail says how a log file ends.
type Tail struct {
	Records int
	// ValidSize is the length of the readable part.
	ValidSize int64
	// Torn is how many bytes behind it were dropped.
	Torn int64
	// Closed is set if the log was closed properly.
	Closed bool
}

// Read calls fn with every record of a log. The payload is only valid during
// the call. It returns an error that wraps base.ErrCorrupt if a record that had
// been synced is damaged; damage that a crash explains is reported in Tail.
func Read(fs vfs.FS, dir string, num uint64, fn func(payload []byte) error) (Tail, error) {
	name := FileName(dir, num)
	b, err := vfs.ReadFile(fs, name)
	if err != nil {
		return Tail{}, err
	}
	t, err := read(b, num, fn)
	if err != nil {
		return t, fmt.Errorf("%s: %w", filepath.Base(name), err)
	}
	return t, nil
}

func read(b []byte, num uint64, fn func([]byte) error) (Tail, error) {
	salt, ok := parseFileHeader(b, num)
	if !ok {
		// The header is synced before the first record is written, so a file
		// with something behind a bad header was damaged later.
		if len(b) > fileHeader {
			return Tail{}, base.Corruptf("bad log header")
		}
		return Tail{Torn: int64(len(b))}, nil
	}
	t := Tail{ValidSize: fileHeader}
	for off := int64(fileHeader); off < int64(len(b)); {
		h, ok := parseRecord(b, off, salt)
		if !ok || !h.payloadOK {
			return tornOrCorrupt(b, off, salt, t)
		}
		if h.kind == kindClose {
			t.Closed = true
			t.ValidSize = h.next
			if h.next != int64(len(b)) {
				return t, base.Corruptf("%d bytes behind the end mark", int64(len(b))-h.next)
			}
			return t, nil
		}
		if err := fn(h.payload); err != nil {
			return t, err
		}
		t.Records++
		t.ValidSize = h.next
		off = h.next
	}
	return t, nil
}

func parseFileHeader(b []byte, num uint64) (salt uint32, ok bool) {
	if len(b) < fileHeader || string(b[:8]) != fileMagic {
		return 0, false
	}
	if binary.LittleEndian.Uint64(b[8:]) != num ||
		binary.LittleEndian.Uint32(b[24:]) != base.CRC(0, b[:24]) ||
		binary.LittleEndian.Uint32(b[28:]) != 0 {
		return 0, false
	}
	return base.CRC(0, b[16:24]), true
}

type record struct {
	kind      byte
	synced    int64
	payload   []byte
	payloadOK bool
	next      int64
}

// parseRecord reads the record at off. ok is false if there is no valid record
// header there; payloadOK is false if only the header is good.
func parseRecord(b []byte, off int64, salt uint32) (r record, ok bool) {
	if off+recHeader > int64(len(b)) {
		return r, false
	}
	h := b[off : off+recHeader]
	if binary.LittleEndian.Uint32(h) != recordMagic ||
		binary.LittleEndian.Uint32(h[4:]) != headerCRC(salt, off, h) {
		return r, false
	}
	r.kind = h[24]
	r.synced = int64(binary.LittleEndian.Uint64(h[16:]))
	n := int64(binary.LittleEndian.Uint32(h[8:]))
	r.next = off + recHeader + n
	if r.next <= int64(len(b)) {
		r.payload = b[off+recHeader : r.next]
		r.payloadOK = base.CRC(salt, r.payload) == binary.LittleEndian.Uint32(h[12:])
	}
	return r, true
}

// tornOrCorrupt decides what a bad record at off means, by looking for a later
// record that was written when off was already synced.
func tornOrCorrupt(b []byte, off int64, salt uint32, t Tail) (Tail, error) {
	magic := binary.LittleEndian.AppendUint32(nil, recordMagic)
	for i := off + 1; ; {
		j := bytes.Index(b[min(i, int64(len(b))):], magic)
		if j < 0 {
			break
		}
		i += int64(j)
		if r, ok := parseRecord(b, i, salt); ok && r.synced > off {
			return t, base.Corruptf("the record at offset %d is damaged, but was on stable storage up to offset %d",
				off, r.synced)
		}
		i++
	}
	t.Torn = int64(len(b)) - off
	return t, nil
}
