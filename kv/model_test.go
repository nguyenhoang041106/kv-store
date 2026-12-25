package kv

import (
	"bytes"
	"fmt"
	"math/rand"
	"sort"
	"testing"

	"github.com/nguyenhoang041106/kv-store/internal/simfs"
)

// small makes everything tiny, so that a few hundred writes go through many
// flushes and several levels.
func small(fs *simfs.FS) *Options {
	return &Options{
		fs: fs, inline: true, MemtableSize: 2000, TableSize: 600, BlockSize: 128,
		LevelSize: 1500, LevelRatio: 3, L0Compact: 2, L0Stall: 4, CacheSize: 4096,
	}
}

func must(t testing.TB, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

type model map[string]string

func (m model) clone() model {
	c := model{}
	for k, v := range m {
		c[k] = v
	}
	return c
}

func (m model) keys(start, end string, bounded bool) (ks []string) {
	for k := range m {
		if k >= start && (!bounded || k < end) {
			ks = append(ks, k)
		}
	}
	sort.Strings(ks)
	return ks
}

type view interface {
	Get([]byte) ([]byte, bool, error)
	Scan(start, end []byte) *Iterator
}

// compare checks a whole database against the model with one scan.
func compare(v view, m model, start, end string, bounded bool) error {
	var e []byte
	if bounded {
		e = []byte(end)
	}
	it := v.Scan([]byte(start), e)
	defer it.Close()
	return compareIter(it, m, start, end, bounded)
}

func compareIter(it *Iterator, m model, start, end string, bounded bool) error {
	for _, k := range m.keys(start, end, bounded) {
		if !it.Next() {
			return fmt.Errorf("scan ended before %q (%v)", k, it.Err())
		}
		if string(it.Key()) != k || string(it.Value()) != m[k] {
			return fmt.Errorf("scan gave %q=%.20q, want %q=%.20q", it.Key(), it.Value(), k, m[k])
		}
	}
	if it.Next() {
		return fmt.Errorf("scan gave %q too much", it.Key())
	}
	return it.Err()
}

func randKey(rng *rand.Rand) string {
	if rng.Intn(200) == 0 {
		return ""
	}
	return fmt.Sprintf("k%02d", rng.Intn(60))
}

func randValue(rng *rand.Rand) string {
	n := rng.Intn(60)
	if rng.Intn(40) == 0 {
		n = 3000 // larger than a block and a memtable
	}
	return string(bytes.Repeat([]byte{byte('a' + rng.Intn(26))}, n))
}

// fill puts random writes into a batch and the same into the model.
func fill(rng *rand.Rand, b interface {
	Put(k, v []byte)
	Delete(k []byte)
}, m model) {
	for n := 1 + rng.Intn(4); n > 0; n-- {
		k := randKey(rng)
		if rng.Intn(3) == 0 {
			b.Delete([]byte(k))
			delete(m, k)
		} else {
			v := randValue(rng)
			b.Put([]byte(k), []byte(v))
			m[k] = v
		}
	}
}

// TestAgainstAMap runs random operations on the database and on a Go map and
// compares every answer.
func TestAgainstAMap(t *testing.T) {
	seeds := 60
	if testing.Short() {
		seeds = 10
	}
	for seed := 0; seed < seeds; seed++ {
		t.Run(fmt.Sprint(seed), func(t *testing.T) {
			t.Parallel()
			rng := rand.New(rand.NewSource(int64(seed)))
			fs := simfs.New()
			opt := small(fs)
			opt.Sync = SyncMode(seed % 3)
			db, err := Open("d", opt)
			must(t, err)
			m := model{}
			type frozen struct {
				s *Snapshot
				i *Iterator
				m model
			}
			var snaps []frozen
			for op := 0; op < 1500; op++ {
				switch p := rng.Intn(100); {
				case p < 60:
					b := &Batch{}
					fill(rng, b, m)
					must(t, db.Apply(b))
				case p < 65:
					must(t, db.Update(func(tx *Tx) error {
						k := randKey(rng)
						v, ok, err := tx.Get([]byte(k))
						if want, wok := m[k]; err != nil || ok != wok || string(v) != want {
							t.Fatalf("tx.Get(%q) = %q %v %v", k, v, ok, err)
						}
						fill(rng, tx, m)
						v, ok, err = tx.Get([]byte(k))
						if want, wok := m[k]; err != nil || ok != wok || string(v) != want {
							t.Fatalf("tx.Get(%q) after writing = %q %v %v", k, v, ok, err)
						}
						return nil
					}))
				case p < 85:
					k := randKey(rng)
					v, ok, err := db.Get([]byte(k))
					if want, wok := m[k]; err != nil || ok != wok || string(v) != want {
						t.Fatalf("op %d: Get(%q) = %.20q %v %v, want %.20q %v", op, k, v, ok, err, want, wok)
					}
				case p < 92:
					a, b := randKey(rng), randKey(rng)
					if err := compare(db, m, a, b, rng.Intn(4) > 0); err != nil {
						t.Fatalf("op %d: %v", op, err)
					}
				case p < 94:
					s, err := db.Snapshot()
					must(t, err)
					snaps = append(snaps, frozen{s, db.Scan(nil, nil), m.clone()})
				case p < 97 && len(snaps) > 0:
					i := rng.Intn(len(snaps))
					f := snaps[i]
					if err := compare(f.s, f.m, "", "", false); err != nil {
						t.Fatalf("op %d: snapshot: %v", op, err)
					}
					if err := compareIter(f.i, f.m, "", "", false); err != nil {
						t.Fatalf("op %d: iterator: %v", op, err)
					}
					f.s.Close()
					must(t, f.i.Close())
					snaps = append(snaps[:i], snaps[i+1:]...)
				case p == 97:
					must(t, db.Compact())
				case p == 98 && rng.Intn(3) == 0:
					for _, f := range snaps {
						f.s.Close()
						f.i.Close()
					}
					snaps = nil
					must(t, db.Close())
					db, err = Open("d", opt)
					must(t, err)
					if !db.recovery.Clean || db.recovery.Torn != 0 {
						t.Fatalf("after Close: %+v", db.recovery)
					}
				}
			}
			for _, f := range snaps {
				f.s.Close()
				f.i.Close()
			}
			must(t, compare(db, m, "", "", false))
			must(t, db.Compact())
			must(t, compare(db, m, "", "", false))
			st := db.Stats()
			entries, deletes, levels := 0, 0, 0
			for _, l := range st.Levels {
				entries, deletes = entries+l.Entries, deletes+l.Deletes
				if l.Tables > 0 {
					levels++
				}
			}
			// After a full compaction there is nothing left but the live data.
			if entries != len(m) || deletes != 0 || levels > 1 {
				t.Fatalf("%d entries with %d deletes in %d levels for %d keys", entries, deletes, levels, len(m))
			}
			must(t, db.Close())
			must(t, check(fs, "d"))
			noOrphans(t, fs, st)
		})
	}
}

// noOrphans checks that files are removed once nothing needs them.
func noOrphans(t *testing.T, fs *simfs.FS, st Stats) {
	t.Helper()
	f, err := listFiles(fs, "d")
	must(t, err)
	tables := 0
	for _, l := range st.Levels {
		tables += l.Tables
	}
	if len(f.tables) != tables || len(f.logs) != 1 {
		t.Fatalf("%d table files for %d tables, %d logs", len(f.tables), tables, len(f.logs))
	}
}
