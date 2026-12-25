package kv

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/fnv"
	"math/rand"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/nguyenhoang041106/kv-store/internal/simfs"
)

// history is the independent record of a crash test: what the database would
// hold after each batch, and how many batches it had promised to keep.
type history struct {
	states [][2]uint64 // states[i] identifies the contents after i batches
	m      model
	kept   int // the first kept batches must survive
}

func newHistory() *history { return &history{states: make([][2]uint64, 1), m: model{}} }

func (h *history) issued() int { return len(h.states) - 1 }

// fingerprint identifies the contents. Hashes of the entries are added up, so
// the order does not matter.
func fingerprint(m model) (sum [2]uint64) {
	for k, v := range m {
		h := fnv.New128a()
		fmt.Fprintf(h, "%d %s", len(k), k)
		h.Write([]byte(v))
		d := h.Sum(nil)
		sum[0] += binary.BigEndian.Uint64(d)
		sum[1] += binary.BigEndian.Uint64(d[8:])
	}
	return sum
}

func contents(db *DB) ([2]uint64, model, error) {
	m := model{}
	it := db.Scan(nil, nil)
	for it.Next() {
		m[string(it.Key())] = string(it.Value())
	}
	return fingerprint(m), m, it.Close()
}

// verify checks that the database holds exactly the first n batches for some n
// that covers everything promised, and makes that the new starting point.
func (h *history) verify(db *DB) error {
	got, m, err := contents(db)
	if err != nil {
		return err
	}
	for n := h.issued(); n >= h.kept; n-- {
		if h.states[n] == got {
			h.states, h.m, h.kept = h.states[:n+1], m, n
			return nil
		}
	}
	for n := h.kept - 1; n >= 0; n-- {
		if h.states[n] == got {
			return fmt.Errorf("LOST WRITES: found the state after %d batches, %d were acknowledged", n, h.kept)
		}
	}
	return fmt.Errorf("BROKEN STATE: the contents match no point in the history (%d issued, %d acknowledged)", h.issued(), h.kept)
}

// workload writes random batches until n are done or the disk fails. Now and
// then it compacts, closes and reopens, or lets several batches pile up before
// it waits for them.
func workload(db *DB, reopen func() (*DB, error), rng *rand.Rand, h *history, n int, processCrash bool) (*DB, error) {
	for i := 0; i < n; i++ {
		switch rng.Intn(40) {
		case 0:
			if err := db.Compact(); err != nil {
				return db, err
			}
		case 1:
			if err := db.Close(); err != nil {
				return nil, err
			}
			h.kept = h.issued()
			var err error
			if db, err = reopen(); err != nil {
				return nil, err
			}
		case 2:
			if err := db.Sync(); err != nil {
				return db, err
			}
			h.kept = h.issued()
		}
		var seq uint64
		for j := []int{1, 1, 1, 4}[rng.Intn(4)]; j > 0; j-- {
			b := &Batch{}
			fill(rng, b, h.m)
			h.states = append(h.states, fingerprint(h.m)) // before the call: a failed write may still survive
			var err error
			if seq, err = db.ApplyAsync(b); err != nil {
				return db, err
			}
		}
		if err := db.WaitDurable(seq); err != nil {
			return db, err
		}
		if db.opt.Sync == SyncAlways || processCrash {
			h.kept = h.issued()
		}
	}
	return db, nil
}

type crashCase struct {
	seed     int64
	survival simfs.Survival
	sync     SyncMode
	faults   simfs.Faults
	batches  int
	cuts     []int // operations after which the power goes, one per generation
}

// runCrash opens a database, writes, cuts the power, recovers and checks, once
// for every entry of cuts. A cut may also hit the recovery itself. It returns
// the number of operations of the last generation.
func runCrash(c crashCase) (ops int, err error) {
	rng := rand.New(rand.NewSource(c.seed))
	fs := simfs.New()
	h := newHistory()
	for _, cut := range c.cuts {
		fs.SetFaults(c.faults)
		if cut > 0 {
			fs.CutPowerAt(cut)
		}
		opt := small(fs)
		opt.Sync = c.sync
		reopen := func() (*DB, error) { return Open("d", opt) }
		db, err := reopen()
		if err == nil {
			// The cut may have come at the very end of Open, where it only removes
			// old files. Then there is nothing to read any more.
			err = h.verify(db)
			if err != nil && !errors.Is(err, simfs.ErrPowerCut) {
				return 0, err
			}
			if err == nil {
				db, err = workload(db, reopen, rng, h, c.batches, c.survival == simfs.KeepAll)
			}
		}
		ops = fs.Ops()
		if err != nil && !errors.Is(err, simfs.ErrPowerCut) {
			return ops, err
		}
		fs = fs.PowerCut(c.survival, rng)
		if db != nil {
			db.Close()
		}
	}
	opt := small(fs)
	db, err := Open("d", opt)
	if err != nil {
		return ops, err
	}
	if err := h.verify(db); err != nil {
		return ops, err
	}
	if err := db.Close(); err != nil {
		return ops, err
	}
	return ops, check(fs, "d")
}

// parallel runs fn(0..n-1) on all cores.
func parallel(n int, fn func(i int)) {
	var next atomic.Int64
	var wg sync.WaitGroup
	for w := 0; w < runtime.GOMAXPROCS(0); w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				i := int(next.Add(1)) - 1
				if i >= n {
					return
				}
				fn(i)
			}
		}()
	}
	wg.Wait()
}

// TestPowerCutAtEveryOperation cuts the power at every single file operation
// of a workload that flushes, compacts and reopens.
func TestPowerCutAtEveryOperation(t *testing.T) {
	seeds := int64(3)
	if testing.Short() {
		seeds = 1
	}
	var total atomic.Int64
	for seed := int64(0); seed < seeds; seed++ {
		for _, survival := range []simfs.Survival{simfs.LoseAll, simfs.KeepAll, simfs.KeepSome} {
			for _, sync := range []SyncMode{SyncAlways, SyncNever} {
				c := crashCase{seed: seed, survival: survival, sync: sync, batches: 80, cuts: []int{0}}
				ops, err := runCrash(c)
				if err != nil {
					t.Fatalf("%+v: %v", c, err)
				}
				total.Add(int64(ops))
				parallel(ops, func(i int) {
					c := c
					c.cuts = []int{i + 1}
					if _, err := runCrash(c); err != nil {
						t.Errorf("%+v: %v", c, err)
					}
				})
				if t.Failed() {
					return
				}
			}
		}
	}
	t.Logf("%d power cuts", total.Load())
}

// TestRepeatedPowerCuts lets one database go through many cuts in a row. Short
// distances hit the recovery itself, sometimes several times.
func TestRepeatedPowerCuts(t *testing.T) {
	n := 3000
	if testing.Short() {
		n = 300
	}
	parallel(n, func(i int) {
		rng := rand.New(rand.NewSource(int64(i) + 1e6))
		c := crashCase{
			seed: int64(i), survival: simfs.Survival(i % 3), sync: SyncMode(i / 3 % 3), batches: 60,
		}
		for g := 0; g < 8; g++ {
			c.cuts = append(c.cuts, 1+rng.Intn([]int{12, 40, 300}[rng.Intn(3)]))
		}
		if _, err := runCrash(c); err != nil {
			t.Errorf("%+v: %v", c, err)
		}
	})
}

// TestTheCrashTestCanFail runs the same test on disks that lie about syncing.
// If it did not find lost writes there, passing it would mean nothing.
func TestTheCrashTestCanFail(t *testing.T) {
	for name, f := range map[string]simfs.Faults{
		"file sync ignored":      {IgnoreFileSync: true},
		"directory sync ignored": {IgnoreDirSync: true},
	} {
		var bad atomic.Int64
		const n = 200
		parallel(n, func(i int) {
			c := crashCase{seed: int64(i), survival: simfs.LoseAll, faults: f, batches: 60, cuts: []int{50 + i}}
			if _, err := runCrash(c); err != nil {
				bad.Add(1)
			}
		})
		if bad.Load() < n*9/10 {
			t.Errorf("%s: noticed in only %d of %d runs", name, bad.Load(), n)
		}
	}
}

// diskFault runs a workload on a failing disk, checks that nothing is
// acknowledged after the failure and that reads go on, then cuts the power.
func diskFault(seed int64, f simfs.Faults, want error) (hit bool, err error) {
	rng := rand.New(rand.NewSource(seed))
	fs := simfs.New()
	h := newHistory()
	opt := small(fs)
	reopen := func() (*DB, error) { return Open("d", opt) }
	db, err := reopen()
	if err != nil {
		return false, err
	}
	fs.SetFaults(f)
	db, err = workload(db, reopen, rng, h, 80, false)
	hit = err != nil
	if hit && !errors.Is(err, want) {
		return true, fmt.Errorf("unexpected error: %w", err)
	}
	if db != nil {
		if hit && db.Err() != nil {
			if err := db.Put([]byte("x"), nil); !errors.Is(err, ErrReadOnly) {
				return true, fmt.Errorf("a write after the failure returned %v", err)
			}
			if err := h.clone().verify(db); err != nil {
				return true, fmt.Errorf("reading after the failure: %w", err)
			}
		}
		db.Close()
	}
	after := fs.PowerCut(simfs.LoseAll, rng)
	db, err = Open("d", small(after))
	if err != nil {
		return hit, err
	}
	defer db.Close()
	return hit, h.verify(db)
}

func (h *history) clone() *history {
	return &history{states: h.states, m: h.m.clone(), kept: h.kept}
}

func TestFailedSyncStopsWritesAndLosesNothing(t *testing.T) {
	var hits atomic.Int64
	parallel(400, func(i int) {
		hit, err := diskFault(int64(i%5), simfs.Faults{FailSyncAt: 1 + i/5}, simfs.ErrSync)
		if err != nil {
			t.Errorf("sync %d: %v", i, err)
		}
		if hit {
			hits.Add(1)
		}
	})
	if hits.Load() < 300 {
		t.Fatalf("only %d faults were hit", hits.Load())
	}
}

func TestFullDiskStopsWritesAndLosesNothing(t *testing.T) {
	var hits atomic.Int64
	parallel(600, func(i int) {
		hit, err := diskFault(int64(i%5), simfs.Faults{Limited: true, FreeBytes: int64(i * 47)}, simfs.ErrNoSpace)
		if err != nil {
			t.Errorf("%d bytes free: %v", i*47, err)
		}
		if hit {
			hits.Add(1)
		}
	})
	if hits.Load() < 300 {
		t.Fatalf("only %d faults were hit", hits.Load())
	}
}

// TestConcurrentWritersAndPowerCut uses the real background tasks and group
// commit. Each writer counts upwards in its own keys, two per batch.
func TestConcurrentWritersAndPowerCut(t *testing.T) {
	runs := 300
	if testing.Short() {
		runs = 50
	}
	for run := 0; run < runs; run++ {
		rng := rand.New(rand.NewSource(int64(run)))
		fs := simfs.New()
		const writers = 8
		var issued, acked [writers]int
		for gen := 0; gen < 3; gen++ {
			fs.CutPowerAt(20 + rng.Intn(400))
			opt := small(fs)
			opt.inline = false
			db, err := Open("d", opt)
			if err == nil {
				var wg sync.WaitGroup
				for w := 0; w < writers; w++ {
					wg.Add(1)
					go func() {
						defer wg.Done()
						for {
							issued[w]++
							v := []byte(fmt.Sprintf("%08d%s", issued[w], strings.Repeat("x", issued[w]%50)))
							b := &Batch{}
							b.Put([]byte(fmt.Sprintf("a%d", w)), v)
							b.Put([]byte(fmt.Sprintf("b%d", w)), v)
							if db.Apply(b) != nil {
								return
							}
							acked[w] = issued[w]
							got, _, err := db.Get([]byte(fmt.Sprintf("a%d", w)))
							if err == nil && string(got) != string(v) {
								t.Errorf("run %d: wrote %q, read %q", run, v, got)
								return
							}
						}
					}()
				}
				wg.Wait()
				db.Close()
			}
			fs = fs.PowerCut(simfs.KeepSome, rng)
			for w := range issued { // a later generation counts on from here
				issued[w] += 1
			}
			db, err = Open("d", small(fs))
			if err != nil {
				t.Fatalf("run %d: %v", run, err)
			}
			for w := 0; w < writers; w++ {
				a, _, _ := db.Get([]byte(fmt.Sprintf("a%d", w)))
				b, _, _ := db.Get([]byte(fmt.Sprintf("b%d", w)))
				var n int
				if len(a) > 0 {
					fmt.Sscanf(string(a[:8]), "%d", &n)
				}
				if string(a) != string(b) {
					t.Fatalf("run %d writer %d: half a batch: %q %q", run, w, a, b)
				}
				if n < acked[w] || n > issued[w] {
					t.Fatalf("run %d writer %d: found %d, acknowledged %d, issued %d", run, w, n, acked[w], issued[w])
				}
				acked[w] = max(acked[w], n)
			}
			db.Close()
		}
	}
}
