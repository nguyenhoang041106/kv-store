// Package manifest stores which files make up the database.
//
// The manifest is one small file that is replaced as a whole: the new version
// is written under a temporary name, synced, renamed over the old one, and the
// directory is synced. A crash at any point leaves either the old or the new
// version. Replacing it is the single step that makes a flush or a compaction
// take effect.
package manifest

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"path/filepath"

	"github.com/nguyenhoang041106/kv-store/internal/base"
	"github.com/nguyenhoang041106/kv-store/internal/vfs"
)

const (
	// Name is the file name of the manifest.
	Name    = "MANIFEST"
	tmpName = "MANIFEST.tmp"
	format  = 1
)

// NumLevels is the number of levels.
const NumLevels = 7

// Table describes one table file. Keys are user keys.
type Table struct {
	Num      uint64 `json:"num"`
	Size     int64  `json:"size"`
	Entries  int    `json:"entries"`
	Deletes  int    `json:"deletes"`
	Old      int    `json:"old"` // versions that hide behind a newer one
	Smallest []byte `json:"smallest"`
	Largest  []byte `json:"largest"`
}

// Manifest is the state of the database apart from the log.
type Manifest struct {
	Format int `json:"format"`
	// NextFile is higher than the number of every file in use.
	NextFile uint64 `json:"next_file"`
	// Log is the oldest log file that is still needed.
	Log uint64 `json:"log"`
	// LastSeq is the newest sequence number stored in tables. The first record
	// of the oldest log follows it directly.
	LastSeq uint64 `json:"last_seq"`
	// Levels lists the tables. Level 0 is ordered oldest first and its tables
	// may overlap; every other level is ordered by key without overlap.
	Levels [NumLevels][]Table `json:"levels"`
}

// Save replaces the manifest in dir.
func Save(fsys vfs.FS, dir string, m *Manifest) error {
	m.Format = format
	body, err := json.Marshal(m)
	if err != nil {
		return err
	}
	tmp := filepath.Join(dir, tmpName)
	if err := fsys.Remove(tmp); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	f, err := fsys.Create(tmp)
	if err != nil {
		return err
	}
	_, err = f.Write(append(fmt.Appendf(nil, "kv-manifest %08x\n", base.CRC(0, body)), body...))
	if err == nil {
		err = f.Sync()
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		return err
	}
	if err := fsys.Rename(tmp, filepath.Join(dir, Name)); err != nil {
		return err
	}
	return fsys.SyncDir(dir)
}

// Load reads the manifest in dir. The error wraps fs.ErrNotExist if there is
// none, and base.ErrCorrupt if it is damaged.
func Load(fsys vfs.FS, dir string) (*Manifest, error) {
	b, err := vfs.ReadFile(fsys, filepath.Join(dir, Name))
	if err != nil {
		return nil, err
	}
	m, err := parse(b)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", Name, err)
	}
	return m, nil
}

func parse(b []byte) (*Manifest, error) {
	head, body, ok := bytes.Cut(b, []byte("\n"))
	if !ok || string(head) != fmt.Sprintf("kv-manifest %08x", base.CRC(0, body)) {
		return nil, base.Corruptf("bad checksum")
	}
	m := &Manifest{}
	if err := json.Unmarshal(body, m); err != nil {
		return nil, base.Corruptf("%v", err)
	}
	if m.Format != format {
		return nil, fmt.Errorf("format %d is not supported", m.Format)
	}
	return m, nil
}
