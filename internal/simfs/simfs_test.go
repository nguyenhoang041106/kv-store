package simfs

import (
	"bytes"
	"math/rand"
	"testing"

	"github.com/nguyenhoang041106/kv-store/internal/vfs"
)

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func create(t *testing.T, f *FS, name string, data string, sync bool) {
	t.Helper()
	x, err := f.Create(name)
	must(t, err)
	_, err = x.Write([]byte(data))
	must(t, err)
	if sync {
		must(t, x.Sync())
	}
	must(t, x.Close())
}

func TestUnsyncedDataIsLost(t *testing.T) {
	f := New()
	x, err := f.Create("d/a")
	must(t, err)
	x.Write([]byte("kept"))
	must(t, x.Sync())
	must(t, f.SyncDir("d"))
	x.Write([]byte("lost"))
	after := f.PowerCut(LoseAll, nil)
	if got := string(after.Contents("d/a")); got != "kept" {
		t.Fatalf("got %q", got)
	}
}

func TestSyncedFileWithoutDirSyncHasNoName(t *testing.T) {
	f := New()
	create(t, f, "d/a", "x", true)
	if after := f.PowerCut(LoseAll, nil); after.Contents("d/a") != nil {
		t.Fatal("the name survived without a directory sync")
	}
}

func TestUnsyncedRenameKeepsOldFile(t *testing.T) {
	f := New()
	create(t, f, "d/a", "old", true)
	must(t, f.SyncDir("d"))
	create(t, f, "d/tmp", "new", true)
	must(t, f.Rename("d/tmp", "d/a"))
	c := f.PowerCut(LoseAll, nil)
	if got := string(c.Contents("d/a")); got != "old" {
		t.Fatalf("got %q", got)
	}
}

func TestKeepAllIsAProcessCrash(t *testing.T) {
	f := New()
	create(t, f, "d/a", "hello", false)
	c := f.PowerCut(KeepAll, nil)
	if got := string(c.Contents("d/a")); got != "hello" {
		t.Fatalf("got %q", got)
	}
}

func TestKeepSomeTearsAWriteAtSectorBorders(t *testing.T) {
	data := bytes.Repeat([]byte{1}, 10*SectorSize)
	torn, holes := false, false
	for seed := int64(0); seed < 50; seed++ {
		f := New()
		x, _ := f.Create("d/a")
		must(t, f.SyncDir("d"))
		x.Write(data[:100])
		x.Write(data[100:])
		got := f.PowerCut(KeepSome, rand.New(rand.NewSource(seed))).Contents("d/a")
		if len(got) < len(data) {
			torn = true
		}
		if bytes.IndexByte(got, 0) >= 0 {
			holes = true
		}
	}
	if !torn || !holes {
		t.Fatalf("torn=%v holes=%v, want both", torn, holes)
	}
}

func TestPowerCutAtOperation(t *testing.T) {
	f := New()
	f.CutPowerAt(2)
	x, err := f.Create("d/a")
	must(t, err)
	if _, err := x.Write([]byte("x")); err != ErrPowerCut {
		t.Fatalf("got %v", err)
	}
	if err := f.SyncDir("d"); err != ErrPowerCut {
		t.Fatalf("got %v", err)
	}
}

func TestLockIsExclusive(t *testing.T) {
	f := New()
	l, err := f.Lock("d/LOCK")
	must(t, err)
	if _, err := f.Lock("d/LOCK"); err == nil {
		t.Fatal("second lock succeeded")
	}
	l.Close()
	_, err = f.Lock("d/LOCK")
	must(t, err)
}

var _ vfs.FS = (*FS)(nil)
