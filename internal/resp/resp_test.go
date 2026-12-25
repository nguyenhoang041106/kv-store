package resp

import (
	"bytes"
	"errors"
	"io"
	"reflect"
	"runtime"
	"strings"
	"testing"
	"testing/iotest"
)

func TestCommand(t *testing.T) {
	in := "*2\r\n$3\r\nGET\r\n$1\r\nk\r\n*1\r\n$0\r\n\r\n*1\r\n$4\r\na\r\nb\r\n"
	for name, src := range map[string]io.Reader{
		"at once": strings.NewReader(in), "byte by byte": iotest.OneByteReader(strings.NewReader(in)),
	} {
		r := NewReader(src, Limits{})
		for _, want := range [][]string{{"GET", "k"}, {""}, {"a\r\nb"}} {
			got, err := r.Command()
			if err != nil {
				t.Fatalf("%s: %v", name, err)
			}
			var s []string
			for _, a := range got {
				s = append(s, string(a))
			}
			if !reflect.DeepEqual(s, want) {
				t.Fatalf("%s: got %q, want %q", name, s, want)
			}
		}
		if _, err := r.Command(); err != io.EOF {
			t.Fatalf("%s: at the end: %v", name, err)
		}
	}
}

func TestBadCommands(t *testing.T) {
	for _, in := range []string{
		"PING\r\n", "POST / HTTP/1.1\r\n", "\r\n", "*0\r\n", "*-1\r\n", "*+1\r\n$1\r\na\r\n", "*01\r\n$1\r\na\r\n",
		"*1\n$1\na\n", "*1\r\n:1\r\n", "*1\r\n$-1\r\n", "*1\r\n$1\r\nab\r\n", "*1\r\n$9\r\n123456789\r\n",
		"*9\r\n$1\r\na\r\n", "*99999999999999999999\r\n", "*2\r\n$5\r\n12345\r\n$4\r\n1234\r\n",
		"*" + strings.Repeat("1", 100000) + "\r\n",
	} {
		if _, err := NewReader(strings.NewReader(in), Limits{Args: 4, Bytes: 8}).Command(); !errors.Is(err, ErrProtocol) {
			t.Errorf("%.30q: %v", in, err)
		}
	}
	whole := "*2\r\n$3\r\nGET\r\n$1\r\nk\r\n"
	for n := 1; n < len(whole); n++ {
		if _, err := NewReader(strings.NewReader(whole[:n]), Limits{}).Command(); err != io.ErrUnexpectedEOF {
			t.Errorf("cut after %d bytes: %v", n, err)
		}
	}
}

func TestClaimedLengthTakesNoMemory(t *testing.T) {
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	for i := 0; i < 100; i++ {
		NewReader(strings.NewReader("*1\r\n$268435456\r\nabc"), Limits{}).Command()
	}
	runtime.ReadMemStats(&after)
	if used := after.TotalAlloc - before.TotalAlloc; used > 100<<20 {
		t.Fatalf("%d bytes allocated", used)
	}
}

func TestReplies(t *testing.T) {
	var b []byte
	b = AppendArray(b, 5)
	b = AppendSimple(b, "OK")
	b = AppendInt(b, -7)
	b = AppendNil(b)
	b = AppendBulk(b, "x\r\ny")
	b = AppendArray(b, 0)
	b = AppendError(b, "ERR two\r\nlines")
	r := NewReader(bytes.NewReader(b), Limits{})
	got, err := r.Reply()
	if want := []any{"OK", int64(-7), nil, []byte("x\r\ny"), []any{}}; err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("got %#v, %v", got, err)
	}
	if got, err := r.Reply(); err != nil || got != Error("ERR two  lines") {
		t.Fatalf("got %#v, %v", got, err)
	}
}

// Whatever is accepted must be the canonical encoding of what comes out.
func FuzzCommand(f *testing.F) {
	f.Add([]byte("*2\r\n$3\r\nGET\r\n$1\r\nk\r\n"))
	f.Add([]byte("*1\r\n$0\r\n\r\n*1\r\n$2\r\n\r\n\r\n"))
	f.Fuzz(func(t *testing.T, in []byte) {
		r := NewReader(bytes.NewReader(in), Limits{Args: 100, Bytes: 1000})
		var again []byte
		for {
			args, err := r.Command()
			if err != nil {
				break
			}
			again = AppendCommand(again, args...)
		}
		if !bytes.HasPrefix(in, again) {
			t.Fatalf("%q was read as %q", in, again)
		}
		NewReader(bytes.NewReader(in), Limits{Args: 100, Bytes: 1000}).Reply()
	})
}
