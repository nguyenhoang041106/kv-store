package sstable

import (
	"bytes"
	"errors"
	"fmt"
	"math/rand"
	"sort"
	"testing"

	"github.com/nguyenhoang041106/kv-store/internal/base"
	"github.com/nguyenhoang041106/kv-store/internal/simfs"
)

type entry struct {
	k base.Key
	v []byte
}

func randomEntries(rng *rand.Rand, n int) []entry {
	seen := map[string]bool{}
	var es []entry
	for i := 0; i < n; i++ {
		u := []byte(fmt.Sprintf("key-%x", rng.Intn(n)))
		if rng.Intn(20) == 0 {
			u = make([]byte, rng.Intn(30))
			rng.Read(u)
		}
		e := entry{base.Key{User: u, Seq: uint64(rng.Intn(n) + 1), Kind: base.Set}, nil}
		if rng.Intn(5) == 0 {
			e.k.Kind = base.Delete
		} else {
			e.v = bytes.Repeat([]byte{byte(i)}, rng.Intn(200))
			if rng.Intn(100) == 0 {
				e.v = bytes.Repeat([]byte{byte(i)}, 20000)
			}
		}
		if id := e.k.String(); !seen[id] {
			seen[id] = true
			es = append(es, e)
		}
	}
	sort.Slice(es, func(i, j int) bool { return base.Compare(es[i].k, es[j].k) < 0 })
	return es
}

func buildTable(t testing.TB, es []entry, blockSize int) (*simfs.FS, Info) {
	t.Helper()
	fs := simfs.New()
	f, err := fs.Create("t")
	if err != nil {
		t.Fatal(err)
	}
	w := NewWriter(f, blockSize)
	for _, e := range es {
		if err := w.Add(e.k, e.v); err != nil {
			t.Fatal(err)
		}
	}
	info, err := w.Finish()
	if err != nil {
		t.Fatal(err)
	}
	return fs, info
}

func openTable(fs *simfs.FS, c *Cache) (*Reader, error) {
	f, err := fs.Open("t")
	if err != nil {
		return nil, err
	}
	return Open(f, 7, c)
}

func TestTableAgainstASortedSlice(t *testing.T) {
	for seed := int64(0); seed < 30; seed++ {
		rng := rand.New(rand.NewSource(seed))
		es := randomEntries(rng, 1+rng.Intn(3000))
		fs, info := buildTable(t, es, []int{1, 200, 4096}[seed%3])
		r, err := openTable(fs, NewCache(1<<20))
		if err != nil {
			t.Fatal(err)
		}
		if err := r.Check(); err != nil {
			t.Fatal(err)
		}
		if info.Entries != len(es) || !bytes.Equal(info.Smallest, es[0].k.User) ||
			!bytes.Equal(info.Largest, es[len(es)-1].k.User) || info.Size != int64(len(fs.Contents("t"))) {
			t.Fatalf("%+v", info)
		}
		it := r.Iter(true)
		compare := func(i int) {
			for ; it.Valid(); it.Next() {
				if base.Compare(it.Key(), es[i].k) != 0 || it.Key().Kind != es[i].k.Kind || !bytes.Equal(it.Value(), es[i].v) {
					t.Fatalf("seed %d entry %d: %v, want %v", seed, i, it.Key(), es[i].k)
				}
				i++
			}
			if i != len(es) || it.Err() != nil {
				t.Fatalf("seed %d: stopped at %d of %d: %v", seed, i, len(es), it.Err())
			}
		}
		it.First()
		compare(0)
		for n := 0; n < 50; n++ {
			k := es[rng.Intn(len(es))].k
			k.Seq = uint64(rng.Intn(3000))
			if rng.Intn(3) == 0 {
				k.User = append(append([]byte(nil), k.User...), 0)
			}
			i := sort.Search(len(es), func(i int) bool { return base.Compare(es[i].k, k) >= 0 })
			it.SeekGE(k)
			compare(i)
			v, kind, ok, err := r.Get(k.User, k.Seq)
			found := i < len(es) && bytes.Equal(es[i].k.User, k.User)
			if err != nil || ok != found || (ok && (kind != es[i].k.Kind || !bytes.Equal(v, es[i].v))) {
				t.Fatalf("Get(%v) = %v %v %v", k, kind, ok, err)
			}
		}
	}
}

func TestEveryDamagedByteIsNoticed(t *testing.T) {
	es := randomEntries(rand.New(rand.NewSource(3)), 60)
	fs, _ := buildTable(t, es, 300)
	good := fs.Contents("t")
	for i := range good {
		b := append([]byte(nil), good...)
		b[i] ^= 0x40
		fs.SetContents("t", b)
		r, err := openTable(fs, nil)
		if err == nil {
			err = r.Check()
		}
		if !errors.Is(err, base.ErrCorrupt) {
			t.Fatalf("damage at %d of %d: %v", i, len(good), err)
		}
	}
	for cut := range good {
		fs.SetContents("t", good[:cut])
		if _, err := openTable(fs, nil); !errors.Is(err, base.ErrCorrupt) {
			t.Fatalf("cut at %d: %v", cut, err)
		}
	}
}

func TestBloomFalsePositiveRate(t *testing.T) {
	var hs []uint64
	for i := 0; i < 100000; i++ {
		hs = append(hs, bloomHash([]byte(fmt.Sprint("in", i))))
	}
	b := buildBloom(hs)
	for _, h := range hs {
		if !bloomMayContain(b, h) {
			t.Fatal("false negative")
		}
	}
	wrong := 0
	for i := 0; i < 100000; i++ {
		if bloomMayContain(b, bloomHash([]byte(fmt.Sprint("out", i)))) {
			wrong++
		}
	}
	// Theory for 10 bits per key and 7 probes: (1-e^(-7/10))^7 = 0.82 %.
	if wrong < 600 || wrong > 1100 {
		t.Fatalf("%d false positives in 100000, expected about 820", wrong)
	}
}

func TestOutOfOrderIsRefused(t *testing.T) {
	fs := simfs.New()
	f, _ := fs.Create("t")
	w := NewWriter(f, 0)
	w.Add(base.Key{User: []byte("b"), Seq: 1, Kind: base.Set}, nil)
	if w.Add(base.Key{User: []byte("a"), Seq: 2, Kind: base.Set}, nil) == nil {
		t.Fatal("accepted")
	}
}

func TestCacheStaysWithinItsSize(t *testing.T) {
	c := NewCache(16 * 1000)
	for i := uint64(0); i < 1000; i++ {
		c.put(1, i, make([]byte, 100))
	}
	var used int64
	for i := range c.shards {
		used += c.shards[i].used
	}
	if used > 16*1000 || used < 8*1000 {
		t.Fatalf("%d bytes used", used)
	}
	if c.get(1, 999) == nil {
		t.Fatal("the newest block is gone")
	}
}

func FuzzOpen(f *testing.F) {
	fs, _ := buildTable(f, randomEntries(rand.New(rand.NewSource(1)), 20), 200)
	f.Add(fs.Contents("t"))
	f.Fuzz(func(t *testing.T, b []byte) {
		fs := simfs.New()
		fs.SetContents("t", b)
		if r, err := openTable(fs, nil); err == nil {
			r.Check() // must not panic
		}
	})
}

// FuzzBlock skips the checksums, which hide the decoder from random input.
func FuzzBlock(f *testing.F) {
	var b blockBuilder
	for i := 0; i < 40; i++ {
		b.add(base.AppendKey(nil, base.Key{User: []byte(fmt.Sprintf("k%02d", i)), Seq: 1, Kind: base.Set}), []byte("v"))
	}
	f.Add(b.finish(), []byte("k17"))
	f.Fuzz(func(t *testing.T, b, k []byte) {
		var i blockIter
		i.init(b)
		for i.first(); i.valid; i.step() {
		}
		if i.init(b); i.err == nil {
			i.seekGE(base.Key{User: k, Seq: 5})
		}
	})
}
