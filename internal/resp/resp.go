// Package resp implements the part of the Redis serialization protocol
// (version 2) that the server and its client need.
//
// A command is an array of byte strings: "*2\r\n$3\r\nGET\r\n$1\r\nk\r\n". The
// older inline form, a plain line of text, is refused on purpose. Because of
// that, a web page that makes a browser send an HTTP request to the port cannot
// smuggle commands in.
package resp

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"strconv"
)

// ErrProtocol is wrapped by errors about malformed input.
var ErrProtocol = errors.New("protocol error")

func protocolf(format string, args ...any) error {
	return fmt.Errorf("%w: %s", ErrProtocol, fmt.Sprintf(format, args...))
}

// Limits bound what one command may use.
type Limits struct {
	Args  int   // number of strings
	Bytes int64 // sum of their lengths
}

// DefaultLimits fit the largest batch that the database accepts.
var DefaultLimits = Limits{Args: 1 << 20, Bytes: 256 << 20}

// Reader reads commands or replies.
type Reader struct {
	r     *bufio.Reader
	lim   Limits
	buf   []byte
	ends  []int
	args  [][]byte
	depth int
}

// NewReader returns a Reader. A zero field of lim means the default.
func NewReader(r io.Reader, lim Limits) *Reader {
	if lim.Args == 0 {
		lim.Args = DefaultLimits.Args
	}
	if lim.Bytes == 0 {
		lim.Bytes = DefaultLimits.Bytes
	}
	return &Reader{r: bufio.NewReaderSize(r, 64<<10), lim: lim}
}

// Buffered returns the number of bytes that can be read without waiting.
func (r *Reader) Buffered() int { return r.r.Buffered() }

// line reads up to CR LF and returns the text in front of it.
func (r *Reader) line() ([]byte, error) {
	l, err := r.r.ReadSlice('\n')
	if err == bufio.ErrBufferFull {
		return nil, protocolf("line too long")
	}
	if err != nil {
		if err == io.EOF && len(l) > 0 {
			err = io.ErrUnexpectedEOF
		}
		return nil, err
	}
	if len(l) < 2 || l[len(l)-2] != '\r' {
		return nil, protocolf("line does not end in CR LF")
	}
	return l[:len(l)-2], nil
}

// number parses a decimal integer, strictly.
func number(b []byte) (int64, error) {
	n, err := strconv.ParseInt(string(b), 10, 64)
	if err != nil || strconv.FormatInt(n, 10) != string(b) {
		return 0, protocolf("bad number %.20q", b)
	}
	return n, nil
}

func unexpected(err error) error {
	if err == io.EOF {
		return io.ErrUnexpectedEOF
	}
	return err
}

// body appends n bytes and the CR LF behind them to dst, without the CR LF. It
// makes room as data arrives: a claimed length alone does not take up memory.
func (r *Reader) body(dst []byte, n int64) ([]byte, error) {
	for n > 0 {
		step := min(n, 64<<10)
		start := len(dst)
		dst = append(dst, make([]byte, step)...)
		if _, err := io.ReadFull(r.r, dst[start:]); err != nil {
			return dst, unexpected(err)
		}
		n -= step
	}
	var end [2]byte
	if _, err := io.ReadFull(r.r, end[:]); err != nil {
		return dst, unexpected(err)
	}
	if end != [2]byte{'\r', '\n'} {
		return dst, protocolf("string is longer than announced")
	}
	return dst, nil
}

// Command reads one command. The result is valid until the next call. It
// returns io.EOF only between commands.
func (r *Reader) Command() ([][]byte, error) {
	if cap(r.buf) > 1<<20 {
		r.buf = nil // do not hold on to the space of one huge command
	}
	r.buf, r.ends = r.buf[:0], r.ends[:0]
	l, err := r.line()
	if err != nil {
		return nil, err
	}
	if len(l) == 0 || l[0] != '*' {
		return nil, protocolf("expected an array")
	}
	n, err := number(l[1:])
	if err != nil {
		return nil, err
	}
	if n < 1 || n > int64(r.lim.Args) {
		return nil, protocolf("a command cannot have %d parts", n)
	}
	for i := int64(0); i < n; i++ {
		l, err := r.line()
		if err != nil {
			return nil, unexpected(err)
		}
		if len(l) == 0 || l[0] != '$' {
			return nil, protocolf("expected a string")
		}
		size, err := number(l[1:])
		if err != nil {
			return nil, err
		}
		if size < 0 || size > r.lim.Bytes-int64(len(r.buf)) {
			return nil, protocolf("command too large")
		}
		if r.buf, err = r.body(r.buf, size); err != nil {
			return nil, err
		}
		r.ends = append(r.ends, len(r.buf))
	}
	if cap(r.args) > 1<<12 {
		r.args = nil
	}
	r.args = r.args[:0]
	start := 0
	for _, end := range r.ends {
		r.args = append(r.args, r.buf[start:end:end])
		start = end
	}
	return r.args, nil
}

// Error is an error reply.
type Error string

func (e Error) Error() string { return string(e) }

// Reply reads one reply: a string (simple), []byte, int64, Error, nil or
// []any.
func (r *Reader) Reply() (any, error) {
	l, err := r.line()
	if err != nil {
		return nil, err
	}
	if len(l) == 0 {
		return nil, protocolf("empty reply")
	}
	kind, rest := l[0], l[1:]
	switch kind {
	case '+':
		return string(rest), nil
	case '-':
		return Error(rest), nil
	case ':':
		return number(rest)
	case '$', '*':
		n, err := number(rest)
		if err != nil {
			return nil, err
		}
		if n == -1 {
			return nil, nil
		}
		if kind == '$' {
			if n < 0 || n > r.lim.Bytes {
				return nil, protocolf("bad length %d", n)
			}
			b, err := r.body([]byte{}, n)
			if err != nil {
				return nil, err
			}
			return b, nil
		}
		if n < 0 || n > int64(r.lim.Args) || r.depth > 4 {
			return nil, protocolf("bad array")
		}
		r.depth++
		defer func() { r.depth-- }()
		list := []any{}
		for ; n > 0; n-- {
			v, err := r.Reply()
			if err != nil {
				return nil, unexpected(err)
			}
			list = append(list, v)
		}
		return list, nil
	}
	return nil, protocolf("unknown reply type %q", kind)
}

// The Append functions add one element to a buffer.

// AppendArray adds the head of an array; n elements must follow.
func AppendArray(b []byte, n int) []byte { return head(b, '*', int64(n)) }

// AppendInt adds an integer.
func AppendInt(b []byte, n int64) []byte { return head(b, ':', n) }

// AppendNil adds the null string.
func AppendNil(b []byte) []byte { return append(b, "$-1\r\n"...) }

// AppendBulk adds a byte string.
func AppendBulk[T string | []byte](b []byte, s T) []byte {
	b = head(b, '$', int64(len(s)))
	b = append(b, s...)
	return append(b, '\r', '\n')
}

// AppendSimple adds a short status such as OK.
func AppendSimple(b []byte, s string) []byte { return text(b, '+', s) }

// AppendError adds an error.
func AppendError(b []byte, s string) []byte { return text(b, '-', s) }

// AppendCommand adds a command.
func AppendCommand[T string | []byte](b []byte, args ...T) []byte {
	b = AppendArray(b, len(args))
	for _, a := range args {
		b = AppendBulk(b, a)
	}
	return b
}

func head(b []byte, kind byte, n int64) []byte {
	b = append(b, kind)
	b = strconv.AppendInt(b, n, 10)
	return append(b, '\r', '\n')
}

// text adds a line. Line breaks inside s would end it early, so they become
// spaces.
func text(b []byte, kind byte, s string) []byte {
	b = append(b, kind)
	for i := 0; i < len(s); i++ {
		if c := s[i]; c == '\r' || c == '\n' {
			b = append(b, ' ')
		} else {
			b = append(b, c)
		}
	}
	return append(b, '\r', '\n')
}
