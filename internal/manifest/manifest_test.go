package manifest

import (
	"errors"
	"io/fs"
	"math/rand"
	"reflect"
	"testing"

	"github.com/nguyenhoang041106/kv-store/internal/base"
	"github.com/nguyenhoang041106/kv-store/internal/simfs"
)

func sample(n uint64) *Manifest {
	m := &Manifest{NextFile: n, Log: n - 1, LastSeq: n * 100}
	m.Levels[0] = []Table{{Num: n, Size: 10, Entries: 2, Smallest: []byte{0, 0xFF}, Largest: []byte("z")}}
	return m
}

func TestRoundTrip(t *testing.T) {
	f := simfs.New()
	if _, err := Load(f, "d"); !errors.Is(err, fs.ErrNotExist) {
		t.Fatal(err)
	}
	for _, n := range []uint64{5, 6} {
		if err := Save(f, "d", sample(n)); err != nil {
			t.Fatal(err)
		}
		got, err := Load(f, "d")
		if err != nil {
			t.Fatal(err)
		}
		want := sample(n)
		want.Format = format
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("got %+v", got)
		}
	}
}

func TestEveryDamagedByteIsNoticed(t *testing.T) {
	f := simfs.New()
	if err := Save(f, "d", sample(5)); err != nil {
		t.Fatal(err)
	}
	good := f.Contents("d/MANIFEST")
	for i := range good {
		b := append([]byte(nil), good...)
		b[i] ^= 1
		if _, err := parse(b); !errors.Is(err, base.ErrCorrupt) {
			t.Fatalf("damage at %d: %v", i, err)
		}
	}
}

func TestPowerCutLeavesOldOrNew(t *testing.T) {
	for cut := 1; cut <= 7; cut++ {
		for seed := int64(0); seed < 50; seed++ {
			f := simfs.New()
			if err := Save(f, "d", sample(5)); err != nil {
				t.Fatal(err)
			}
			f.CutPowerAt(f.Ops() + cut)
			err := Save(f, "d", sample(6))
			after := f.PowerCut(simfs.KeepSome, rand.New(rand.NewSource(seed)))
			got, lerr := Load(after, "d")
			if lerr != nil {
				t.Fatalf("cut %d seed %d: %v", cut, seed, lerr)
			}
			if err == nil && got.NextFile != 6 {
				t.Fatalf("cut %d seed %d: a finished save was lost", cut, seed)
			}
		}
	}
}
