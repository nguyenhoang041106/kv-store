package wal

import (
	"bytes"
	"errors"
	"fmt"
	"math/rand"
	"testing"

	"github.com/nguyenhoang041106/kv-store/internal/base"
	"github.com/nguyenhoang041106/kv-store/internal/simfs"
)

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func readAll(b []byte) (got []string, tail Tail, err error) {
	tail, err = read(b, 1, func(p []byte) error {
		got = append(got, string(p))
		return nil
	})
	return got, tail, err
}

func payload(i int) string { return fmt.Sprintf("%d-", i) + string(bytes.Repeat([]byte{'p'}, i*7%40)) }

// build writes n records, syncing after each, and returns the file and the
// offset at which each record starts.
func build(t testing.TB, n int, closeIt bool) (b []byte, starts []int64) {
	fs := simfs.New()
	w, err := Create(fs, "d", 1)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < n; i++ {
		starts = append(starts, w.Size())
		w.Append([]byte(payload(i)), uint64(i))
		tag, err := w.Sync()
		if err != nil || tag != uint64(i) {
			t.Fatal(tag, err)
		}
	}
	starts = append(starts, w.Size())
	if closeIt {
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
	}
	return fs.Contents("d/000001.wal"), starts
}

func TestRoundTrip(t *testing.T) {
	b, _ := build(t, 20, true)
	got, tail, err := readAll(b)
	must(t, err)
	if len(got) != 20 || !tail.Closed || tail.Torn != 0 || tail.ValidSize != int64(len(b)) {
		t.Fatalf("%d records, %+v", len(got), tail)
	}
	for i, p := range got {
		if p != payload(i) {
			t.Fatalf("record %d: %q", i, p)
		}
	}
}

// A log cut off at any byte gives exactly the records that were complete.
func TestTruncationAtEveryByte(t *testing.T) {
	b, starts := build(t, 12, false)
	for cut := 0; cut <= len(b); cut++ {
		got, tail, err := readAll(b[:cut])
		must(t, err)
		want := 0
		for want < 12 && starts[want+1] <= int64(cut) {
			want++
		}
		if len(got) != want {
			t.Fatalf("cut at %d: %d records, want %d", cut, len(got), want)
		}
		if tail.ValidSize+tail.Torn != int64(cut) {
			t.Fatalf("cut at %d: %+v", cut, tail)
		}
	}
}

// After a proper close, no damaged bit may go unnoticed: either the log is
// refused, or (damage to the end mark itself) every record is still there.
func TestEveryBitFlipAfterCloseIsNoticed(t *testing.T) {
	b, starts := build(t, 8, true)
	refused := 0
	for i := 0; i < len(b)*8; i++ {
		c := append([]byte(nil), b...)
		c[i/8] ^= 1 << (i % 8)
		got, _, err := readAll(c)
		if errors.Is(err, base.ErrCorrupt) {
			refused++
			continue
		}
		must(t, err)
		if int64(i/8) < starts[8] {
			t.Fatalf("flip of bit %d went unnoticed", i)
		}
		if len(got) != 8 {
			t.Fatalf("flip of bit %d: %d records", i, len(got))
		}
	}
	if refused < int(starts[8])*8 {
		t.Fatalf("only %d flips refused", refused)
	}
}

// Without the end mark, damage to a synced record is still noticed as long as
// a later record exists that was written after the sync.
func TestDamageInTheMiddleOfAnOpenLog(t *testing.T) {
	b, starts := build(t, 8, false)
	for i := fileHeader; i < int(starts[7]); i++ {
		c := append([]byte(nil), b...)
		c[i] ^= 0xFF
		if _, _, err := readAll(c); !errors.Is(err, base.ErrCorrupt) {
			t.Fatalf("damage at %d: %v", i, err)
		}
	}
	// The last record has no later witness: it looks like a torn tail.
	c := append([]byte(nil), b...)
	c[len(c)-1] ^= 0xFF
	got, tail, err := readAll(c)
	must(t, err)
	if len(got) != 7 || tail.Torn == 0 {
		t.Fatalf("%d records, %+v", len(got), tail)
	}
}

// Several records written by one sync may reach the disk in any order. A hole
// in front of an intact record is then a torn tail, not corruption.
func TestHoleInsideTheLastSyncIsTorn(t *testing.T) {
	fs := simfs.New()
	w, err := Create(fs, "d", 1)
	must(t, err)
	w.Append([]byte("safe"), 1)
	_, err = w.Sync()
	must(t, err)
	hole := w.Size()
	w.Append([]byte("lost"), 2)
	w.Append([]byte("intact"), 3)
	_, err = w.Flush()
	must(t, err)
	b := fs.Contents("d/000001.wal")
	clear(b[hole : hole+recHeader])
	got, tail, err := readAll(b)
	must(t, err)
	if len(got) != 1 || tail.ValidSize != hole {
		t.Fatalf("%q %+v", got, tail)
	}
}

// A stored value that contains a copy of a log must not be mistaken for
// records of the log it is stored in.
func TestLogInsideAValueIsNotARecord(t *testing.T) {
	inner, _ := build(t, 5, false)
	fs := simfs.New()
	w, err := Create(fs, "d", 1)
	must(t, err)
	w.Append([]byte("safe"), 1)
	_, err = w.Sync()
	must(t, err)
	start := w.Size()
	w.Append(inner, 2)
	_, err = w.Flush()
	must(t, err)
	b := fs.Contents("d/000001.wal")
	b[start] ^= 1
	got, _, err := readAll(b)
	must(t, err)
	if len(got) != 1 {
		t.Fatalf("%d records", len(got))
	}
}

func TestPowerCutKeepsSyncedRecords(t *testing.T) {
	for seed := int64(0); seed < 300; seed++ {
		rng := rand.New(rand.NewSource(seed))
		fs := simfs.New()
		w, err := Create(fs, "d", 1)
		must(t, err)
		n, synced := rng.Intn(40), -1
		var want []string
		for i := 0; i < n; i++ {
			p := string(bytes.Repeat([]byte{byte(i + 1)}, rng.Intn(1500)))
			want = append(want, p)
			w.Append([]byte(p), uint64(i))
			switch rng.Intn(4) {
			case 0:
				tag, err := w.Sync()
				must(t, err)
				synced = int(tag)
			case 1:
				_, err := w.Flush()
				must(t, err)
			}
		}
		after := fs.PowerCut(simfs.KeepSome, rng)
		var got []string
		_, err = Read(after, "d", 1, func(p []byte) error { got = append(got, string(p)); return nil })
		if err != nil {
			t.Fatalf("seed %d: %v", seed, err)
		}
		if len(got) <= synced {
			t.Fatalf("seed %d: %d records, %d were synced", seed, len(got), synced+1)
		}
		for i := range got {
			if got[i] != want[i] {
				t.Fatalf("seed %d: record %d differs", seed, i)
			}
		}
	}
}

func TestWrongFileNumberIsRefused(t *testing.T) {
	b, _ := build(t, 1, false)
	if _, err := read(b, 2, func([]byte) error { return nil }); !errors.Is(err, base.ErrCorrupt) {
		t.Fatal(err)
	}
}

func FuzzRead(f *testing.F) {
	b, _ := build(f, 5, true)
	f.Add(b)
	f.Add(b[:len(b)-3])
	f.Fuzz(func(t *testing.T, b []byte) {
		readAll(b) // must not panic
	})
}
