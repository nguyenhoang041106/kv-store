package kv

import (
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/nguyenhoang041106/kv-store/internal/simfs"
)

// TestReadersSeeWholeBatches has writers that set all keys to one number in one
// batch. Whatever a reader looks at, all keys must agree.
func TestReadersSeeWholeBatches(t *testing.T) {
	for _, mode := range []SyncMode{SyncAlways, SyncNever} {
		opt := small(simfs.New())
		opt.inline = false
		opt.MemtableSize = 64 << 10
		opt.Sync = mode
		db, err := Open("d", opt)
		if err != nil {
			t.Fatal(err)
		}
		const keys = 50
		stop := make(chan struct{})
		var writers, readers sync.WaitGroup
		for r := 0; r < 4; r++ {
			readers.Add(1)
			go func() {
				defer readers.Done()
				for {
					select {
					case <-stop:
						return
					default:
					}
					n, first := 0, ""
					it := db.Scan(nil, nil)
					for it.Next() {
						if n == 0 {
							first = string(it.Value())
						} else if string(it.Value()) != first {
							t.Errorf("%s holds %s, the first key %s", it.Key(), it.Value(), first)
							it.Close()
							return
						}
						n++
					}
					if err := it.Close(); err != nil || (n != 0 && n != keys) {
						t.Errorf("%d keys, %v", n, err)
						return
					}
				}
			}()
		}
		for w := 0; w < 4; w++ {
			writers.Add(1)
			go func() {
				defer writers.Done()
				for i := 0; i < 1500; i++ {
					b := &Batch{}
					// Last key first, so that a reader does not run after the writer.
					for k := keys - 1; k >= 0; k-- {
						b.Put([]byte(fmt.Sprintf("k%02d", k)), []byte(fmt.Sprintf("%d-%d", w, i)))
					}
					if err := db.Apply(b); err != nil {
						t.Error(err)
						return
					}
				}
			}()
		}
		writers.Wait()
		close(stop)
		readers.Wait()
		if err := db.Close(); err != nil {
			t.Error(err)
		}
	}
}

// TestOneWaitCoversManyBatches: batches that are applied without waiting reach
// the operating system together, and nobody sees them before that.
func TestOneWaitCoversManyBatches(t *testing.T) {
	for _, mode := range []SyncMode{SyncAlways, SyncInterval, SyncNever} {
		t.Run(mode.String(), func(t *testing.T) {
			disk := simfs.New()
			db, err := Open("db", &Options{fs: disk, Sync: mode, SyncEvery: time.Hour})
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			before := disk.Ops()
			var seq uint64
			for i := range 100 {
				var b Batch
				b.Put(fmt.Appendf(nil, "%03d", i), []byte("v"))
				if seq, err = db.ApplyAsync(&b); err != nil {
					t.Fatal(err)
				}
			}
			if _, ok, _ := db.Get([]byte("000")); ok {
				t.Error("a write is visible before it has left the process")
			}
			if err := db.WaitDurable(seq); err != nil {
				t.Fatal(err)
			}
			if n := disk.Ops() - before; n > 2 {
				t.Errorf("%d file operations for 100 batches", n)
			}
			for i := range 100 {
				if _, ok, _ := db.Get(fmt.Appendf(nil, "%03d", i)); !ok {
					t.Errorf("write %d is not visible", i)
				}
			}
		})
	}
}
