package memtable

import (
	"fmt"
	"math/rand"
	"sort"
	"sync"
	"testing"

	"github.com/nguyenhoang041106/kv-store/internal/base"
)

func TestOrderAndGetAgainstASortedSlice(t *testing.T) {
	rng := rand.New(rand.NewSource(1))
	tab := New()
	var all []base.Key
	for seq := uint64(1); seq <= 5000; seq++ {
		k := base.Key{User: []byte(fmt.Sprintf("k%03d", rng.Intn(500))), Seq: seq, Kind: base.Kind(rng.Intn(2))}
		tab.Add(k, []byte(fmt.Sprint(seq)))
		all = append(all, k)
	}
	sort.Slice(all, func(i, j int) bool { return base.Compare(all[i], all[j]) < 0 })
	it, i := tab.Iter(), 0
	for it.First(); it.Valid(); it.Next() {
		if base.Compare(it.Key(), all[i]) != 0 || string(it.Value()) != fmt.Sprint(all[i].Seq) {
			t.Fatalf("entry %d: %v, want %v", i, it.Key(), all[i])
		}
		i++
	}
	if i != len(all) || tab.Len() != len(all) || tab.MaxSeq() != 5000 {
		t.Fatalf("%d entries", i)
	}
	for n := 0; n < 5000; n++ {
		user, seq := fmt.Sprintf("k%03d", rng.Intn(510)), uint64(rng.Intn(5100))
		var want *base.Key
		for i := range all { // all is sorted newest first within a key
			if string(all[i].User) == user && all[i].Seq <= seq {
				want = &all[i]
				break
			}
		}
		v, kind, ok := tab.Get([]byte(user), seq)
		if ok != (want != nil) || (ok && (string(v) != fmt.Sprint(want.Seq) || kind != want.Kind)) {
			t.Fatalf("Get(%s, %d) = %q %v %v, want %v", user, seq, v, kind, ok, want)
		}
	}
}

func TestReadersRunNextToTheWriter(t *testing.T) {
	tab := New()
	done := make(chan struct{})
	var wg sync.WaitGroup
	for r := 0; r < 4; r++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-done:
					return
				default:
				}
				it := tab.Iter()
				var last base.Key
				for it.First(); it.Valid(); it.Next() {
					if last.User != nil && base.Compare(last, it.Key()) >= 0 {
						t.Error("out of order")
						return
					}
					last = it.Key()
				}
			}
		}()
	}
	for i := 0; i < 20000; i++ {
		tab.Add(base.Key{User: []byte(fmt.Sprintf("%05d", (i*7919)%20000)), Seq: uint64(i + 1), Kind: base.Set}, nil)
	}
	close(done)
	wg.Wait()
}

// Every insert lands directly in front of the entry the reader looks for,
// between the reader's last step and its answer.
func TestGetNextToInserts(t *testing.T) {
	for round := 0; round < 50; round++ {
		m := New()
		m.Add(base.Key{User: []byte("k"), Seq: 1, Kind: base.Set}, []byte("v"))
		done := make(chan struct{})
		go func() {
			defer close(done)
			for seq := uint64(5000); seq > 1; seq-- {
				m.Add(base.Key{User: []byte("k"), Seq: seq, Kind: base.Set}, []byte("newer"))
			}
		}()
		for running := true; running; {
			select {
			case <-done:
				running = false
			default:
			}
			if v, _, ok := m.Get([]byte("k"), 1); !ok || string(v) != "v" {
				t.Fatalf("round %d: got %q, %v", round, v, ok)
			}
		}
	}
}

func benchmarkTable(n int) (*Table, [][]byte) {
	t := New()
	keys := make([][]byte, n)
	for i := range keys {
		keys[i] = fmt.Appendf(nil, "key:%09d", rand.Intn(1<<30))
		t.Add(base.Key{User: keys[i], Seq: uint64(i + 1), Kind: base.Set}, nil)
	}
	return t, keys
}

func BenchmarkGet(b *testing.B) {
	t, keys := benchmarkTable(80000)
	for i := 0; b.Loop(); i++ {
		if _, _, ok := t.Get(keys[i*7919%len(keys)], base.MaxSeq); !ok {
			b.Fatal("key is missing")
		}
	}
}

func BenchmarkAdd(b *testing.B) {
	for b.Loop() {
		benchmarkTable(80000)
	}
}
