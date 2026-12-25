package server

import (
	"io"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/nguyenhoang041106/kv-store/internal/resp"
)

const (
	setA    = "*3\r\n$3\r\nSET\r\n$1\r\na\r\n$1\r\n1\r\n"
	partial = "*2\r\n$3\r\nGET\r\n$1"
)

func raw(t *testing.T, addr, text string) net.Conn {
	t.Helper()
	c, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	c.SetDeadline(time.Now().Add(3 * time.Second))
	if _, err := io.WriteString(c, text); err != nil {
		t.Fatal(err)
	}
	return c
}

func expect(t *testing.T, c net.Conn, want string) {
	t.Helper()
	b := make([]byte, len(want))
	if _, err := io.ReadFull(c, b); err != nil || string(b) != want {
		t.Fatalf("got %q, %v, want %q", b, err, want)
	}
}

// A finished command is answered even if only a part of the next one is there.
func TestReplyDoesNotWaitForTheNextCommand(t *testing.T) {
	_, addr := start(t, nil, Config{})
	c := raw(t, addr, setA+partial)
	expect(t, c, "+OK\r\n")
	if v, err := dial(t, addr).Do("GET", "a"); err != nil || string(v.([]byte)) != "1" {
		t.Errorf("another client gets %q, %v", v, err)
	}
	io.WriteString(c, "\r\na\r\n")
	expect(t, c, "$1\r\n1\r\n")
}

func TestReplyAfterTheClientStopsSending(t *testing.T) {
	_, addr := start(t, nil, Config{})
	for _, rest := range []string{"", partial} {
		c := raw(t, addr, setA+rest)
		c.(*net.TCPConn).CloseWrite()
		expect(t, c, "+OK\r\n")
	}
}

func TestReplyDuringShutdown(t *testing.T) {
	s, addr := start(t, nil, Config{})
	c := raw(t, addr, setA+partial)
	time.Sleep(50 * time.Millisecond)
	s.Shutdown(time.Second)
	expect(t, c, "+OK\r\n")
}

// One short command must not make the server build a huge reply.
func TestMGetIsLimited(t *testing.T) {
	_, addr := start(t, nil, Config{})
	c := dial(t, addr)
	if _, err := c.Do("SET", "big", strings.Repeat("v", 8<<20)); err != nil {
		t.Fatal(err)
	}
	if v, err := c.Do("MGET", "big", "big"); err != nil || len(v.([]any)) != 2 {
		t.Error(err)
	}
	args := []string{"MGET"}
	for i := 0; i < 100; i++ {
		args = append(args, "big")
	}
	if _, err := c.Do(args...); err == nil || !strings.Contains(err.Error(), "too large") {
		t.Errorf("got %v", err)
	}
	if v, err := c.Do("PING"); err != nil || v != "PONG" {
		t.Errorf("afterwards: %v, %v", v, err)
	}
}

// Answering "nothing" would look as if the setting had been changed.
func TestConfigSetIsRefused(t *testing.T) {
	_, addr := start(t, nil, Config{})
	c := dial(t, addr)
	if v, err := c.Do("CONFIG", "GET", "save"); err != nil || len(v.([]any)) != 0 {
		t.Errorf("%v, %v", v, err)
	}
	if _, err := c.Do("CONFIG", "SET", "appendfsync", "no"); err == nil {
		t.Error("accepted")
	} else if _, ok := err.(resp.Error); !ok {
		t.Error(err)
	}
}
