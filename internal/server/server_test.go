package server

import (
	"fmt"
	"io"
	"net"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/nguyenhoang041106/kv-store/internal/resp"
	"github.com/nguyenhoang041106/kv-store/kv"
)

func start(t *testing.T, opt *kv.Options, cfg Config) (*Server, string) {
	t.Helper()
	db, err := kv.Open(t.TempDir(), opt)
	if err != nil {
		t.Fatal(err)
	}
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	s := New(db, cfg)
	done := make(chan error, 1)
	go func() { done <- s.Serve(lis) }()
	t.Cleanup(func() {
		s.Shutdown(time.Second)
		if err := <-done; err != nil {
			t.Error(err)
		}
		if err := db.Close(); err != nil {
			t.Error(err)
		}
	})
	return s, lis.Addr().String()
}

func dial(t *testing.T, addr string) *resp.Client {
	t.Helper()
	c, err := resp.Dial(addr)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	return c
}

func b(s string) []byte { return []byte(s) }

func TestCommands(t *testing.T) {
	_, addr := start(t, nil, Config{})
	c := dial(t, addr)
	errText := func(s string) any { return resp.Error("ERR " + s) }
	for _, step := range []struct {
		cmd  string
		want any
	}{
		{"PING", "PONG"},
		{"ping hello", b("hello")},
		{"ECHO x", b("x")},
		{"GET a", nil},
		{"SET a 1", "OK"},
		{"get a", b("1")},
		{"SET a 2 NX", nil},
		{"SET a 2 XX", "OK"},
		{"SET n 2 XX", nil},
		{"SET n 5 NX", "OK"},
		{"SET n 5 EX", errText("syntax error")},
		{"MGET a zz n", []any{b("2"), nil, b("5")}},
		{"EXISTS a zz n a", int64(3)},
		{"INCR n", int64(6)},
		{"INCRBY n -10", int64(-4)},
		{"DECR n", int64(-5)},
		{"DECRBY n 5", int64(-10)},
		{"INCR new", int64(1)},
		{"SET big 9223372036854775807", "OK"},
		{"INCR big", errText("value is not an integer or out of range")},
		{"GET big", b("9223372036854775807")},
		{"SET word abc", "OK"},
		{"INCR word", errText("value is not an integer or out of range")},
		{"CAS word abc def", int64(1)},
		{"CAS word abc ghi", int64(0)},
		{"CAS none _ x", int64(0)},
		{"GET word", b("def")},
		{"DEL word word none", int64(1)},
		{"GET word", nil},
		{"MSET r1 a r2 b r3 c", "OK"},
		{"MSET r1", errText("wrong number of arguments for MSET")},
		{"MSET r1 a r2", errText("wrong number of arguments for MSET")},
		{"RANGE r1 r3", []any{b("r1"), b("a"), b("r2"), b("b")}},
		{"RANGE r2 _", []any{b("r2"), b("b"), b("r3"), b("c"), b("a"), b("2")}[:4]},
		{"RANGE _ _ LIMIT 1", []any{b("a"), b("2")}},
		{"RANGE r1 r3 LIMIT 0", []any{}},
		{"RANGE r1 r3 LIMIT -1", errText("LIMIT must be between 0 and 100000")},
		{"RANGE r1 r3 LIMIT", errText("syntax error")},
		{"RANGE r3 r1", []any{}},
		{"COMPACT", "OK"},
		{"GET r3", b("c")},
		{"SELECT 0", "OK"},
		{"SELECT 1", errText("there is only database 0")},
		{"GET", errText("wrong number of arguments for GET")},
		{"NOPE", errText("unknown command")},
		{"QUIT", "OK"},
	} {
		args := strings.Fields(step.cmd)
		for i := range args {
			if args[i] == "_" {
				args[i] = ""
			}
		}
		got, err := c.Do(args...)
		if e, ok := err.(resp.Error); ok {
			got = e
		} else if err != nil {
			t.Fatalf("%s: %v", step.cmd, err)
		}
		if !reflect.DeepEqual(got, step.want) {
			t.Errorf("%s: got %q, want %q", step.cmd, got, step.want)
		}
	}
	if _, err := c.Do("PING"); err == nil {
		t.Error("the connection is still open after QUIT")
	}
}

// A long pipeline must answer in order, see its own writes, and share syncs.
func TestPipeline(t *testing.T) {
	s, addr := start(t, nil, Config{})
	c := dial(t, addr)
	const n = 1000
	before := s.db.Stats().Syncs
	for i := 0; i < n; i++ {
		c.Send("INCR", "n")
	}
	c.Send("GET", "n")
	c.Send("BAD")
	c.Send("SET", "n", "x")
	c.Send("GET", "n")
	go c.Flush()
	for i := 1; i <= n; i++ {
		if got, err := c.Receive(); err != nil || got != int64(i) {
			t.Fatalf("reply %d: %v, %v", i, got, err)
		}
	}
	for _, want := range []string{"[49 48 48 48] <nil>", "<nil> ERR unknown command", "OK <nil>", "[120] <nil>"} {
		got, err := c.Receive()
		if fmt.Sprint(got, " ", err) != want {
			t.Errorf("got %v %v, want %s", got, err, want)
		}
	}
	if syncs := s.db.Stats().Syncs - before; syncs > n/10 {
		t.Errorf("%d syncs for %d writes in one pipeline", syncs, n)
	}
}

func TestIncrementsFromManyClients(t *testing.T) {
	_, addr := start(t, nil, Config{})
	var wg sync.WaitGroup
	const clients, each = 20, 100
	for i := 0; i < clients; i++ {
		c := dial(t, addr)
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < each; j++ {
				if _, err := c.Do("INCR", "n"); err != nil {
					t.Error(err)
					return
				}
			}
		}()
	}
	wg.Wait()
	if got, err := dial(t, addr).Do("GET", "n"); err != nil || string(got.([]byte)) != fmt.Sprint(clients*each) {
		t.Fatalf("got %s, %v", got, err)
	}
}

// What a browser sends for a web page must not run any command.
func TestHTTPRequestIsRefused(t *testing.T) {
	_, addr := start(t, nil, Config{})
	conn, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	fmt.Fprint(conn, "POST / HTTP/1.1\r\nHost: x\r\n\r\n*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$1\r\nv\r\n")
	conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	got, _ := io.ReadAll(conn)
	if string(got) != "-ERR protocol error: expected an array\r\n" {
		t.Fatalf("got %q", got)
	}
	if v, err := dial(t, addr).Do("GET", "k"); v != nil || err != nil {
		t.Fatalf("the hidden command ran: %q %v", v, err)
	}
}

func TestLimits(t *testing.T) {
	_, addr := start(t, nil, Config{MaxClients: 1})
	c := dial(t, addr)
	if _, err := c.Do("PING"); err != nil {
		t.Fatal(err)
	}
	if _, err := dial(t, addr).Receive(); err == nil || err.Error() != "ERR too many clients" {
		t.Fatalf("second client: %v", err)
	}
	if _, err := c.Do("SET", strings.Repeat("k", kv.MaxKeySize+1), ""); err == nil {
		t.Fatal("an oversized key was accepted")
	}
	big := strings.Repeat("v", 5<<20)
	for _, k := range []string{"a", "b", "c", "d"} {
		if _, err := c.Do("SET", k, big); err != nil {
			t.Fatal(err)
		}
	}
	// 20 MB do not fit in one reply. Going on behind the last key gets them all.
	from, seen := "", ""
	for {
		got, err := c.Do("RANGE", from, "")
		if err != nil {
			t.Fatal(err)
		}
		l := got.([]any)
		if len(l) == 0 {
			break
		}
		for i := 0; i < len(l); i += 2 {
			seen += string(l[i].([]byte))
		}
		from = string(l[len(l)-2].([]byte)) + "\x00"
	}
	if seen != "abcd" {
		t.Fatalf("paging found %q", seen)
	}
}

func TestShutdownFinishesWhatHasArrived(t *testing.T) {
	db, err := kv.Open(t.TempDir(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	lis, _ := net.Listen("tcp", "127.0.0.1:0")
	s := New(db, Config{})
	go s.Serve(lis)
	idle, busy := dial(t, lis.Addr().String()), dial(t, lis.Addr().String())
	idle.Do("PING")
	for i := 0; i < 1000; i++ {
		busy.Send("INCR", "n")
	}
	busy.Flush()
	if _, err := busy.Receive(); err != nil {
		t.Fatal(err)
	}
	s.Shutdown(5 * time.Second)
	acked := 1
	for {
		if _, err := busy.Receive(); err != nil {
			break
		}
		acked++
	}
	v, _, err := db.Get([]byte("n"))
	if err != nil || string(v) != fmt.Sprint(acked) {
		t.Fatalf("%d replies, but the counter is at %s (%v)", acked, v, err)
	}
	if _, err := net.Dial("tcp", lis.Addr().String()); err == nil {
		t.Error("still accepting")
	}
}
