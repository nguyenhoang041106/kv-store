// Package server makes a database available over the network. It speaks a subset
// of the Redis protocol; docs/protocol.md lists the commands.
package server

import (
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/nguyenhoang041106/kv-store/internal/resp"
	"github.com/nguyenhoang041106/kv-store/kv"
)

// Config tunes a server. The zero value is ready for use.
type Config struct {
	MaxClients int           // default 1000
	Limits     resp.Limits   // of one command
	WriteWait  time.Duration // how long a client may leave replies unread, default 1 minute
	Log        *log.Logger   // default: discard
	Backups    string        // where BACKUP puts its copies, default: no backups
}

// Server serves one database.
type Server struct {
	db      *kv.DB
	cfg     Config
	started time.Time

	mu      sync.Mutex
	closing bool
	lis     net.Listener
	conns   map[net.Conn]struct{}
	wg      sync.WaitGroup

	clients, accepted, refused, commands, failed atomic.Int64
}

// New returns a server for db.
func New(db *kv.DB, cfg Config) *Server {
	if cfg.MaxClients == 0 {
		cfg.MaxClients = 1000
	}
	if cfg.WriteWait == 0 {
		cfg.WriteWait = time.Minute
	}
	if cfg.Log == nil {
		cfg.Log = log.New(io.Discard, "", 0)
	}
	return &Server{db: db, cfg: cfg, started: time.Now(), conns: map[net.Conn]struct{}{}}
}

// Serve accepts clients until Shutdown, and then returns nil.
func (s *Server) Serve(lis net.Listener) error {
	s.mu.Lock()
	s.lis = lis
	closing := s.closing
	s.mu.Unlock()
	if closing {
		lis.Close()
	}
	for {
		c, err := lis.Accept()
		if err != nil {
			s.mu.Lock()
			closing := s.closing
			s.mu.Unlock()
			if closing {
				return nil
			}
			if errors.Is(err, net.ErrClosed) {
				return err
			}
			// For example too many open files. It may pass.
			s.cfg.Log.Printf("accept: %v", err)
			time.Sleep(100 * time.Millisecond)
			continue
		}
		s.mu.Lock()
		if s.closing || len(s.conns) >= s.cfg.MaxClients {
			s.mu.Unlock()
			s.refused.Add(1)
			c.SetWriteDeadline(time.Now().Add(time.Second))
			c.Write(resp.AppendError(nil, "ERR too many clients"))
			c.Close()
			continue
		}
		s.conns[c] = struct{}{}
		s.wg.Add(1)
		s.mu.Unlock()
		s.accepted.Add(1)
		s.clients.Add(1)
		go func() {
			defer s.wg.Done()
			defer s.clients.Add(-1)
			ses := &session{s: s, conn: c}
			ses.r = resp.NewReader(ses, s.cfg.Limits)
			ses.run()
			c.Close()
			s.mu.Lock()
			delete(s.conns, c)
			s.mu.Unlock()
		}()
	}
}

// Shutdown stops accepting clients and lets commands that have arrived finish.
// After the grace period it cuts the remaining connections. The database stays
// open.
func (s *Server) Shutdown(grace time.Duration) {
	s.mu.Lock()
	s.closing = true
	if s.lis != nil {
		s.lis.Close()
	}
	for c := range s.conns {
		c.SetReadDeadline(time.Now()) // wakes sessions that wait for a command
	}
	s.mu.Unlock()
	done := make(chan struct{})
	go func() { s.wg.Wait(); close(done) }()
	select {
	case <-done:
		return
	case <-time.After(grace):
	}
	s.mu.Lock()
	for c := range s.conns {
		c.Close()
	}
	s.mu.Unlock()
	<-done
}

// session serves one connection.
//
// Replies to writes are prepared at once but held back until the writes are
// durable. A client that sends many commands without waiting for the replies
// therefore pays for one sync, not for one per command.
type session struct {
	s    *Server
	conn net.Conn
	r    *resp.Reader
	out  []byte

	// The replies in out from byte heldFrom on belong to held commands, which
	// are waiting for the write waitFor.
	holding  bool
	waitFor  uint64
	held     int
	heldFrom int

	quit bool
}

const flushAt = 64 << 10

// Read is where the parser gets its bytes. Everything that has arrived is used up
// at this point, and the client may be waiting for replies before it goes on, so
// they are sent first.
func (c *session) Read(p []byte) (int, error) {
	if err := c.flush(); err != nil {
		return 0, err
	}
	return c.conn.Read(p)
}

func (c *session) run() {
	for !c.quit {
		args, err := c.r.Command()
		if err != nil {
			if errors.Is(err, resp.ErrProtocol) {
				c.settle()
				c.out = resp.AppendError(c.out, "ERR "+err.Error())
				c.flush()
			}
			return
		}
		c.s.commands.Add(1)
		c.command(args)
		if len(c.out) >= flushAt || c.quit {
			if c.flush() != nil {
				return
			}
		}
	}
}

// hold marks the reply that is about to be added as depending on write seq.
func (c *session) hold(seq uint64) {
	if !c.holding {
		c.holding, c.heldFrom = true, len(c.out)
	}
	c.waitFor = seq // numbers only grow
}

// settle waits until all replies in out are true. If the disk fails, the
// prepared replies are replaced by errors: these commands may or may not have
// taken effect.
func (c *session) settle() error {
	if !c.holding {
		return nil
	}
	err := c.s.db.WaitDurable(c.waitFor)
	if err != nil {
		c.out = c.out[:c.heldFrom]
		for ; c.held > 0; c.held-- {
			c.out = resp.AppendError(c.out, "ERR "+err.Error())
			c.s.failed.Add(1)
		}
	}
	c.held, c.holding = 0, false
	return err
}

func (c *session) flush() error {
	c.settle()
	if len(c.out) == 0 {
		return nil
	}
	c.conn.SetWriteDeadline(time.Now().Add(c.s.cfg.WriteWait))
	_, err := c.conn.Write(c.out)
	if cap(c.out) > 1<<20 {
		c.out = nil
	}
	c.out = c.out[:0]
	return err
}

// Info is what the server knows about itself.
type Info struct {
	UptimeSeconds int64    `json:"uptime_seconds"`
	Clients       int64    `json:"clients"`
	Accepted      int64    `json:"accepted"`
	Refused       int64    `json:"refused"`
	Commands      int64    `json:"commands"`
	Failed        int64    `json:"failed"`
	DB            kv.Stats `json:"db"`
}

// Info returns current figures.
func (s *Server) Info() Info {
	return Info{
		UptimeSeconds: int64(time.Since(s.started).Seconds()),
		Clients:       s.clients.Load(), Accepted: s.accepted.Load(), Refused: s.refused.Load(),
		Commands: s.commands.Load(), Failed: s.failed.Load(), DB: s.db.Stats(),
	}
}

func (i Info) text() string {
	d := i.DB
	t := fmt.Sprintf("# Server\r\nuptime_in_seconds:%d\r\nconnected_clients:%d\r\ntotal_connections_received:%d\r\n"+
		"rejected_connections:%d\r\ntotal_commands_processed:%d\r\nfailed_commands:%d\r\n",
		i.UptimeSeconds, i.Clients, i.Accepted, i.Refused, i.Commands, i.Failed)
	t += fmt.Sprintf("\r\n# Database\r\nsync:%s\r\nlast_write:%d\r\nlog_bytes:%d\r\nlog_syncs:%d\r\nbatches:%d\r\n"+
		"memtable_bytes:%d\r\nflushes:%d\r\ncompactions:%d\r\nstalls:%d\r\nstall_ms:%d\r\ncache_hits:%d\r\ncache_misses:%d\r\n"+
		"user_bytes:%d\r\nflushed_bytes:%d\r\ncompacted_bytes:%d\r\nerror:%s\r\n",
		d.Sync, d.LastWrite, d.LogBytes, d.Syncs, d.Commits, d.MemtableBytes, d.Flushes, d.Compactions, d.Stalls,
		d.StallTime.Milliseconds(), d.CacheHits, d.CacheMisses, d.UserBytes, d.FlushedBytes, d.CompactBytes, d.Error)
	for n, l := range d.Levels {
		t += fmt.Sprintf("level%d:tables=%d,bytes=%d,entries=%d,deletes=%d\r\n", n, l.Tables, l.Bytes, l.Entries, l.Deletes)
	}
	return t
}
