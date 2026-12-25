package linear

import (
	"bufio"
	"fmt"
	"io/fs"
	"math/rand"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/nguyenhoang041106/kv-store/internal/resp"
)

func TestCheck(t *testing.T) {
	w := func(v string, call, ret int64) Op { return Op{Kind: Write, New: v, Call: call, Return: ret} }
	r := func(v string, call, ret int64) Op { return Op{Kind: Read, Got: v, Call: call, Return: ret} }
	cas := func(old, new string, done bool, call, ret int64) Op {
		return Op{Kind: CAS, Old: old, New: new, Done: done, Call: call, Return: ret}
	}
	lost := func(o Op) Op { o.Unknown = true; return o }
	for _, c := range []struct {
		name string
		ops  []Op
		want bool
	}{
		{"nothing", nil, true},
		{"read what was written", []Op{w("1", 0, 1), r("1", 2, 3)}, true},
		{"missing at first", []Op{r("", 0, 1), w("1", 2, 3)}, true},
		{"stale read", []Op{w("1", 0, 1), w("2", 2, 3), r("1", 4, 5)}, false},
		{"during a write both are fine", []Op{w("1", 0, 1), w("2", 2, 9), r("1", 3, 4), r("2", 5, 6)}, true},
		{"but not back again", []Op{w("1", 0, 1), w("2", 2, 9), r("2", 3, 4), r("1", 5, 6)}, false},
		{"two swaps cannot both win", []Op{w("1", 0, 1), cas("1", "2", true, 2, 9), cas("1", "3", true, 2, 9)}, false},
		{"one of them can", []Op{w("1", 0, 1), cas("1", "2", true, 2, 9), cas("1", "3", false, 2, 9), r("2", 10, 11)}, true},
		{"a lost write may have happened", []Op{lost(w("1", 0, 5)), r("1", 6, 7)}, true},
		{"or not", []Op{lost(w("1", 0, 5)), r("", 6, 7)}, true},
		{"but not later", []Op{lost(w("1", 0, 5)), r("", 6, 7), r("1", 8, 9)}, false},
		{"an acknowledged write cannot vanish", []Op{w("1", 0, 1), lost(w("2", 2, 5)), r("", 6, 7)}, false},
		{"a lost swap needs its old value", []Op{w("1", 0, 1), lost(cas("3", "2", false, 2, 5)), r("2", 6, 7)}, false},
	} {
		if got := Check(c.ops); got != c.want {
			t.Errorf("%s: %v", c.name, got)
		}
	}
}

// TestCheckAgainstBruteForce compares Check with trying every order.
func TestCheckAgainstBruteForce(t *testing.T) {
	rng := rand.New(rand.NewSource(1))
	valid := 0
	for i := 0; i < 20000; i++ {
		ops := make([]Op, 1+rng.Intn(6))
		value := func() string { return []string{"", "a", "b"}[rng.Intn(3)] }
		for j := range ops {
			call := rng.Int63n(20)
			ops[j] = Op{Kind: Kind(rng.Intn(3)), Old: value(), New: "ab"[rng.Intn(2):][:1], Got: value(), Done: rng.Intn(2) == 0,
				Call: 2 * call, Return: 2*(call+rng.Int63n(8)) + 1, Unknown: rng.Intn(5) == 0}
		}
		want := brute(ops, "")
		if want {
			valid++
		}
		if got := Check(ops); got != want {
			t.Fatalf("%+v: %v, want %v", ops, got, want)
		}
	}
	if valid < 1000 || valid > 19000 {
		t.Errorf("only one side is tested: %d valid", valid)
	}
}

func brute(ops []Op, v string) bool {
	if len(ops) == 0 {
		return true
	}
next:
	for i := range ops {
		for j := range ops {
			if ops[j].Return < ops[i].Call {
				continue next // j must come before i
			}
		}
		rest := append(append([]Op{}, ops[:i]...), ops[i+1:]...)
		for _, n := range ops[i].step(v) {
			if brute(rest, n) {
				return true
			}
		}
	}
	return false
}

// TestServer lets clients fight over a few keys of a real server, kills the
// server several times on the way, and checks the history of every key.
func TestServer(t *testing.T) {
	const clients, keys = 8, 4
	rounds, length := 8, 400*time.Millisecond
	if testing.Short() {
		rounds, length = 3, 200*time.Millisecond
	}
	tmp := t.TempDir()
	bin := filepath.Join(tmp, "kvd")
	// "go test" repeats an old result unless a file that the test has read has
	// changed. It does not know that the server is built from these.
	filepath.WalkDir("../..", func(path string, d fs.DirEntry, _ error) error {
		if filepath.Ext(path) == ".go" || filepath.Ext(path) == ".html" {
			os.ReadFile(path)
		}
		return nil
	})
	if out, err := exec.Command("go", "build", "-o", bin, "../../cmd/kvd").CombinedOutput(); err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
	began := time.Now()
	now := func() int64 { return int64(time.Since(began)) }
	var mu sync.Mutex
	history := make([][]Op, keys)
	unknown := 0

	for round := 0; round < rounds; round++ {
		cmd := exec.Command(bin, "-dir", filepath.Join(tmp, "db"), "-addr", "127.0.0.1:0", "-memtable", "64KiB",
			"-table", "32KiB", "-level", "128KiB")
		pipe, err := cmd.StderrPipe()
		if err != nil {
			t.Fatal(err)
		}
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		lines := bufio.NewScanner(pipe)
		addr := ""
		for addr == "" {
			if !lines.Scan() {
				t.Fatal("the server did not start")
			}
			if _, rest, ok := strings.Cut(lines.Text(), "ready on "); ok {
				addr, _, _ = strings.Cut(rest, ",")
			}
		}
		var open []struct {
			key int
			op  Op
		}
		var wg sync.WaitGroup
		for c := 0; c < clients; c++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				rng := rand.New(rand.NewSource(int64(round*clients + c)))
				conn, err := resp.Dial(addr)
				if err != nil {
					return // killed already
				}
				defer conn.Close()
				last := make([]string, keys)
				for k := range last {
					last[k] = "not read yet" // CAS never matches a missing key
				}
				for n := 0; ; n++ {
					k := rng.Intn(keys)
					key := fmt.Sprint("key", k)
					op := Op{Kind: Kind(rng.Intn(3)), Old: last[k], New: fmt.Sprintf("%d-%d-%d", round, c, n)}
					op.Call = now()
					var reply any
					switch op.Kind {
					case Read:
						reply, err = conn.Do("GET", key)
					case Write:
						reply, err = conn.Do("SET", key, op.New)
					case CAS:
						reply, err = conn.Do("CAS", key, op.Old, op.New)
					}
					op.Return = now()
					mu.Lock()
					if err != nil {
						open = append(open, struct {
							key int
							op  Op
						}{k, op})
						mu.Unlock()
						return
					}
					switch v := reply.(type) {
					case []byte:
						op.Got = string(v)
						last[k] = op.Got
					case int64:
						op.Done = v == 1
					}
					history[k] = append(history[k], op)
					mu.Unlock()
				}
			}()
		}
		time.Sleep(length)
		cmd.Process.Kill()
		wg.Wait()
		cmd.Wait()
		// Whatever the dead server did not answer can only have happened until now.
		for _, o := range open {
			o.op.Unknown, o.op.Return = true, now()
			history[o.key] = append(history[o.key], o.op)
			unknown++
		}
	}
	total, swaps := 0, 0
	for k, ops := range history {
		total += len(ops)
		for _, o := range ops {
			if o.Kind == CAS && o.Done {
				swaps++
			}
		}
		if !Check(ops) {
			t.Errorf("key%d: no order explains the %d operations", k, len(ops))
		}
	}
	if total < 500 || swaps < 10 || unknown == 0 {
		t.Errorf("too little happened: %d operations, %d swaps, %d without a reply", total, swaps, unknown)
	}
	t.Logf("%d operations, %d successful swaps, %d without a reply, %d kills", total, swaps, unknown, rounds)

	// The history is long enough to notice a single stale read.
	for k, ops := range history {
		for i := len(ops) - 1; i >= 0; i-- {
			if ops[i].Kind == Read && ops[i].Got != "" && !ops[i].Unknown {
				ops[i].Got = "0-0-0"
				if Check(ops) {
					t.Errorf("key%d: a wrong read went unnoticed", k)
				}
				break
			}
		}
	}
}
