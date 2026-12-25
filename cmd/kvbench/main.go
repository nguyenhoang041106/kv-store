// Command kvbench measures a server that speaks the Redis protocol. It works the
// same way against kvd and against Redis, so that the two can be compared.
//
// Every client sends -pipeline commands, waits for all replies, and repeats
// (a closed loop). Latency is the time from sending to the last of these replies.
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"math/rand/v2"
	"os"
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/nguyenhoang041106/kv-store/internal/resp"
)

type config struct {
	Addr     string        `json:"-"`
	Op       string        `json:"op"`
	Clients  int           `json:"clients"`
	Pipeline int           `json:"pipeline"`
	Keys     int           `json:"keys"`
	Value    int           `json:"value_bytes"`
	Time     time.Duration `json:"-"`
	Warm     time.Duration `json:"-"`
	Seed     uint64        `json:"-"`
}

type result struct {
	config
	Seconds float64 `json:"seconds"`
	Ops     int     `json:"ops"`
	Missing int     `json:"missing"` // reads that found nothing
	PerSec  float64 `json:"ops_per_second"`
	P50     float64 `json:"p50_ms"`
	P99     float64 `json:"p99_ms"`
	P999    float64 `json:"p999_ms"`
	Max     float64 `json:"max_ms"`
}

func main() {
	var c config
	flag.StringVar(&c.Addr, "addr", "127.0.0.1:7379", "`address` of the server")
	flag.StringVar(&c.Op, "op", "set", "load (every key once, in random order), set, get, or mixed (half of each)")
	flag.IntVar(&c.Clients, "clients", 50, "connections")
	flag.IntVar(&c.Pipeline, "pipeline", 1, "commands sent at once by each client")
	flag.IntVar(&c.Keys, "keys", 1_000_000, "number of different keys, chosen uniformly")
	flag.IntVar(&c.Value, "value", 100, "`bytes` per value")
	flag.DurationVar(&c.Time, "time", 3*time.Second, "how long to measure")
	flag.DurationVar(&c.Warm, "warm", 500*time.Millisecond, "how long to run before measuring")
	flag.Uint64Var(&c.Seed, "seed", 1, "seed for keys and values")
	asJSON := flag.Bool("json", false, "print JSON")
	flag.Parse()
	r, err := run(c)
	if err != nil {
		fmt.Fprintln(os.Stderr, "kvbench:", err)
		os.Exit(1)
	}
	if *asJSON {
		json.NewEncoder(os.Stdout).Encode(r)
		return
	}
	fmt.Printf("%s, %d clients, pipeline %d: %.0f commands/s, latency ms: median %.3f, 99%% %.3f, 99.9%% %.3f, max %.3f",
		c.Op, c.Clients, c.Pipeline, r.PerSec, r.P50, r.P99, r.P999, r.Max)
	if r.Missing > 0 {
		fmt.Printf(" (%d reads found nothing)", r.Missing)
	}
	fmt.Println()
}

func run(c config) (result, error) {
	r := result{config: c}
	switch c.Op {
	case "load", "set", "get", "mixed":
	default:
		return r, fmt.Errorf("unknown -op %q", c.Op)
	}
	if c.Clients < 1 || c.Pipeline < 1 || c.Keys < 1 || c.Value < 0 {
		return r, fmt.Errorf("-clients, -pipeline and -keys must be positive")
	}
	workers := make([]*worker, c.Clients)
	for i := range workers {
		conn, err := resp.Dial(c.Addr)
		if err != nil {
			return r, err
		}
		defer conn.Close()
		workers[i] = &worker{config: c, conn: conn, rng: rand.New(rand.NewPCG(c.Seed, uint64(i)))}
		workers[i].noise = make([]byte, 1<<16+c.Value)
		for j := range workers[i].noise {
			workers[i].noise[j] = byte(workers[i].rng.Uint32())
		}
	}
	start := time.Now()
	from, to := start.Add(c.Warm), start.Add(c.Warm+c.Time)
	if c.Op == "load" {
		from = start
		order := rand.New(rand.NewPCG(c.Seed, 0)).Perm(c.Keys)
		for i, w := range workers {
			w.order = order[i*c.Keys/c.Clients : (i+1)*c.Keys/c.Clients]
		}
	}
	var wg sync.WaitGroup
	for _, w := range workers {
		wg.Go(func() { w.err = w.run(from, to) })
	}
	wg.Wait()
	end := time.Now()

	var all []time.Duration
	for _, w := range workers {
		if w.err != nil {
			return r, w.err
		}
		all = append(all, w.took...)
		r.Ops += w.ops
		r.Missing += w.missing
	}
	if len(all) == 0 {
		return r, fmt.Errorf("nothing was measured: -time is too short")
	}
	r.Seconds = c.Time.Seconds()
	if c.Op == "load" {
		r.Seconds = end.Sub(start).Seconds()
	}
	r.PerSec = float64(r.Ops) / r.Seconds
	slices.Sort(all)
	at := func(q float64) float64 { return all[int(q*float64(len(all)-1))].Seconds() * 1000 }
	r.P50, r.P99, r.P999, r.Max = at(0.5), at(0.99), at(0.999), at(1)
	return r, nil
}

type worker struct {
	config
	conn    *resp.Client
	rng     *rand.Rand
	noise   []byte
	order   []int // keys still to load
	took    []time.Duration
	ops     int
	missing int
	err     error
}

func key(n int) string { return "key:" + strconv.Itoa(1_000_000_000 + n)[1:] }

// run counts the batches whose replies arrived between from and to.
func (w *worker) run(from, to time.Time) error {
	isGet := make([]bool, 0, w.Pipeline)
	for {
		isGet = isGet[:0]
		for range w.Pipeline {
			if w.Op == "load" {
				if len(w.order) == 0 {
					break
				}
				w.set(w.order[0])
				w.order = w.order[1:]
				isGet = append(isGet, false)
				continue
			}
			get := w.Op == "get" || w.Op == "mixed" && w.rng.Uint32()&1 == 0
			if k := w.rng.IntN(w.Keys); get {
				w.conn.Send("GET", key(k))
			} else {
				w.set(k)
			}
			isGet = append(isGet, get)
		}
		if len(isGet) == 0 {
			return nil
		}
		start := time.Now()
		if err := w.conn.Flush(); err != nil {
			return err
		}
		missing := 0
		for _, get := range isGet {
			v, err := w.conn.Receive()
			if err != nil {
				return err
			}
			if !get {
				continue
			}
			if v == nil {
				missing++
			} else if b, ok := v.([]byte); !ok || len(b) != w.Value {
				return fmt.Errorf("a read returned %T of the wrong size", v)
			}
		}
		end := time.Now()
		if w.Op != "load" && end.After(to) {
			return nil
		}
		if end.After(from) {
			w.took = append(w.took, end.Sub(start))
			w.ops += len(isGet)
			w.missing += missing
		}
	}
}

func (w *worker) set(k int) {
	off := w.rng.IntN(1 << 16)
	w.conn.Send("SET", key(k), string(w.noise[off:off+w.Value]))
}
