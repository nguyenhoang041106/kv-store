package server

import (
	"bytes"
	"errors"
	"math"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"

	"github.com/nguyenhoang041106/kv-store/internal/resp"
	"github.com/nguyenhoang041106/kv-store/kv"
)

const (
	defaultRange = 1000
	maxRange     = 100000
	// maxRangeBytes ends a RANGE reply early, so that one command cannot make
	// the server build a reply of any size.
	maxRangeBytes = 8 << 20
	// maxMGetBytes makes MGET fail for the same reason. The largest value fits.
	maxMGetBytes = 2 * kv.MaxValueSize
)

type command struct {
	min, max int // number of arguments behind the name; max -1: no limit
	run      func(c *session, args [][]byte) error
}

var commands map[string]command

func init() {
	commands = map[string]command{
		"PING": {0, 1, ping}, "ECHO": {1, 1, echo}, "QUIT": {0, 0, quit},
		"GET": {1, 1, get}, "MGET": {1, -1, mget}, "EXISTS": {1, -1, exists}, "RANGE": {2, 4, scan},
		"SET": {2, 3, set}, "MSET": {2, -1, mset}, "DEL": {1, -1, del}, "CAS": {3, 3, cas},
		"INCR": {1, 1, incr}, "INCRBY": {2, 2, incr}, "DECR": {1, 1, decr}, "DECRBY": {2, 2, decr},
		"INFO": {0, 1, info}, "COMPACT": {0, 0, compact}, "BACKUP": {1, 1, backup},
		// Common client programs send these when they connect.
		"SELECT": {1, 1, sel}, "COMMAND": {0, -1, empty}, "CLIENT": {1, -1, ok}, "CONFIG": {1, -1, config},
	}
}

var backupName = regexp.MustCompile(`^[A-Za-z0-9_-]{1,100}$`)

var (
	errSyntax  = errors.New("syntax error")
	errInteger = errors.New("value is not an integer or out of range")
)

func (c *session) command(args [][]byte) {
	name := strings.ToUpper(string(args[0][:min(len(args[0]), 32)]))
	cmd, ok := commands[name]
	args = args[1:]
	var err error
	switch {
	case !ok:
		err = errors.New("unknown command")
	case len(args) < cmd.min || (cmd.max >= 0 && len(args) > cmd.max):
		err = errors.New("wrong number of arguments for " + name)
	default:
		err = cmd.run(c, args)
	}
	if err != nil {
		c.s.failed.Add(1)
		c.out = resp.AppendError(c.out, "ERR "+err.Error())
	}
	if c.holding {
		c.held++
	}
}

func ok(c *session, _ [][]byte) error {
	c.out = resp.AppendSimple(c.out, "OK")
	return nil
}

func empty(c *session, _ [][]byte) error {
	c.out = resp.AppendArray(c.out, 0)
	return nil
}

// config knows no settings, and says so when asked to change one.
func config(c *session, args [][]byte) error {
	if !strings.EqualFold(string(args[0]), "GET") {
		return errors.New("settings are given when the server starts")
	}
	return empty(c, nil)
}

func quit(c *session, _ [][]byte) error {
	c.quit = true
	return ok(c, nil)
}

func sel(c *session, args [][]byte) error {
	if string(args[0]) != "0" {
		return errors.New("there is only database 0")
	}
	return ok(c, nil)
}

func ping(c *session, args [][]byte) error {
	if len(args) == 1 {
		return echo(c, args)
	}
	c.out = resp.AppendSimple(c.out, "PONG")
	return nil
}

func echo(c *session, args [][]byte) error {
	c.out = resp.AppendBulk(c.out, args[0])
	return nil
}

func info(c *session, _ [][]byte) error {
	c.out = resp.AppendBulk(c.out, c.s.Info().text())
	return nil
}

func compact(c *session, _ [][]byte) error {
	if err := c.settle(); err != nil {
		return err
	}
	if err := c.s.db.Compact(); err != nil {
		return err
	}
	return ok(c, nil)
}

// backup is BACKUP name. The name is a plain one, so that a client cannot make
// the server write anywhere else.
func backup(c *session, args [][]byte) error {
	name := string(args[0])
	if c.s.cfg.Backups == "" {
		return errors.New("backups are off; start the server with -backups")
	}
	if !backupName.MatchString(name) {
		return errors.New("a backup name is up to 100 letters, digits, - and _")
	}
	if err := c.settle(); err != nil {
		return err
	}
	if err := c.s.db.Backup(filepath.Join(c.s.cfg.Backups, name)); err != nil {
		return err
	}
	return ok(c, nil)
}

// Reads. A client must see its own writes, and readers only see durable ones,
// so a read first waits for the writes in front of it.

func (c *session) value(v []byte, ok bool) {
	if ok {
		c.out = resp.AppendBulk(c.out, v)
	} else {
		c.out = resp.AppendNil(c.out)
	}
}

func get(c *session, args [][]byte) error {
	if err := c.settle(); err != nil {
		return err
	}
	v, ok, err := c.s.db.Get(args[0])
	if err != nil {
		return err
	}
	c.value(v, ok)
	return nil
}

// mget reads all keys at one point in time.
func mget(c *session, args [][]byte) error {
	return c.each(args, func(n int) { c.out = resp.AppendArray(c.out, n) }, c.value, nil)
}

func exists(c *session, args [][]byte) error {
	var n int64
	return c.each(args, nil, func(_ []byte, ok bool) {
		if ok {
			n++
		}
	}, func() { c.out = resp.AppendInt(c.out, n) })
}

func (c *session) each(keys [][]byte, before func(n int), fn func(v []byte, ok bool), after func()) error {
	if err := c.settle(); err != nil {
		return err
	}
	snap, err := c.s.db.Snapshot()
	if err != nil {
		return err
	}
	defer snap.Close()
	start := len(c.out)
	if before != nil {
		before(len(keys))
	}
	for _, k := range keys {
		v, ok, err := snap.Get(k)
		if err != nil {
			c.out = c.out[:start]
			return err
		}
		fn(v, ok)
		if len(c.out)-start > maxMGetBytes {
			c.out = c.out[:start:start]
			return errors.New("the reply would be too large, ask for fewer keys at once")
		}
	}
	if after != nil {
		after()
	}
	return nil
}

// scan is RANGE start end [LIMIT n]. An empty end means no end.
func scan(c *session, args [][]byte) error {
	limit := int64(defaultRange)
	if len(args) > 2 {
		if len(args) != 4 || !strings.EqualFold(string(args[2]), "LIMIT") {
			return errSyntax
		}
		var err error
		if limit, err = integer(args[3]); err != nil {
			return err
		}
		if limit < 0 || limit > maxRange {
			return errors.New("LIMIT must be between 0 and " + strconv.Itoa(maxRange))
		}
	}
	if err := c.settle(); err != nil {
		return err
	}
	end := args[1]
	if len(end) == 0 {
		end = nil
	}
	var body []byte
	n := int64(0)
	it := c.s.db.Scan(args[0], end)
	for n < limit && len(body) < maxRangeBytes && it.Next() {
		body = resp.AppendBulk(body, it.Key())
		body = resp.AppendBulk(body, it.Value())
		n++
	}
	if err := it.Close(); err != nil {
		return err
	}
	c.out = append(resp.AppendArray(c.out, int(2*n)), body...)
	return nil
}

// Writes.

func (c *session) apply(b *kv.Batch) error {
	seq, err := c.s.db.ApplyAsync(b)
	if err != nil {
		return err
	}
	c.hold(seq)
	return ok(c, nil)
}

// update runs fn as a transaction. fn sets what reply uses.
func (c *session) update(fn func(tx *kv.Tx) error, reply func()) error {
	seq, err := c.s.db.UpdateAsync(fn)
	if err != nil {
		return err
	}
	c.hold(seq)
	reply()
	return nil
}

func set(c *session, args [][]byte) error {
	if len(args) == 2 {
		b := &kv.Batch{}
		b.Put(args[0], args[1])
		return c.apply(b)
	}
	var want bool
	switch strings.ToUpper(string(args[2])) {
	case "NX":
	case "XX":
		want = true
	default:
		return errSyntax
	}
	done := false
	return c.update(func(tx *kv.Tx) error {
		_, exists, err := tx.Get(args[0])
		if err != nil {
			return err
		}
		if done = exists == want; done {
			tx.Put(args[0], args[1])
		}
		return nil
	}, func() {
		if done {
			ok(c, nil)
		} else {
			c.out = resp.AppendNil(c.out)
		}
	})
}

func mset(c *session, args [][]byte) error {
	if len(args)%2 != 0 {
		return errors.New("wrong number of arguments for MSET")
	}
	b := &kv.Batch{}
	for i := 0; i < len(args); i += 2 {
		b.Put(args[i], args[i+1])
	}
	return c.apply(b)
}

func del(c *session, args [][]byte) error {
	n := int64(0)
	return c.update(func(tx *kv.Tx) error {
		for _, k := range args {
			_, exists, err := tx.Get(k)
			if err != nil {
				return err
			}
			if exists {
				tx.Delete(k)
				n++
			}
		}
		return nil
	}, func() { c.out = resp.AppendInt(c.out, n) })
}

// cas is CAS key old new: set the key to new if it holds old.
func cas(c *session, args [][]byte) error {
	n := int64(0)
	return c.update(func(tx *kv.Tx) error {
		v, exists, err := tx.Get(args[0])
		if err == nil && exists && bytes.Equal(v, args[1]) {
			tx.Put(args[0], args[2])
			n = 1
		}
		return err
	}, func() { c.out = resp.AppendInt(c.out, n) })
}

func integer(b []byte) (int64, error) {
	if len(b) > 20 {
		return 0, errInteger
	}
	n, err := strconv.ParseInt(string(b), 10, 64)
	if err != nil {
		return 0, errInteger
	}
	return n, nil
}

func incr(c *session, args [][]byte) error { return c.add(args, 1) }
func decr(c *session, args [][]byte) error { return c.add(args, -1) }

func (c *session) add(args [][]byte, by int64) error {
	if len(args) == 2 {
		n, err := integer(args[1])
		if err != nil || n == math.MinInt64 {
			return errInteger
		}
		by *= n
	}
	var n int64
	return c.update(func(tx *kv.Tx) error {
		v, exists, err := tx.Get(args[0])
		if err != nil {
			return err
		}
		if exists {
			if n, err = integer(v); err != nil {
				return err
			}
		}
		if (by > 0 && n > math.MaxInt64-by) || (by < 0 && n < math.MinInt64-by) {
			return errInteger
		}
		n += by
		tx.Put(args[0], strconv.AppendInt(nil, n, 10))
		return nil
	}, func() { c.out = resp.AppendInt(c.out, n) })
}
