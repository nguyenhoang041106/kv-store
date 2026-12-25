// Command kvd serves a database over the network.
package main

import (
	"flag"
	"fmt"
	"log"
	"math"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/nguyenhoang041106/kv-store/internal/server"
	"github.com/nguyenhoang041106/kv-store/kv"
)

func main() {
	log.SetFlags(log.LstdFlags | log.Lmicroseconds)
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func run() error {
	dir := flag.String("dir", "data", "database `directory`")
	addr := flag.String("addr", "127.0.0.1:7379", "`address` to listen on")
	sync := flag.String("sync", "always", "when a write is safe from a power cut: always (before the reply), interval, never")
	every := flag.Duration("sync-every", time.Second, "pause between syncs with -sync interval")
	mem, cache, table, level := size(16<<20), size(64<<20), size(8<<20), size(64<<20)
	flag.Var(&mem, "memtable", "`size` of the table in memory")
	flag.Var(&cache, "cache", "`size` of the memory for blocks of table files, 0 for none")
	flag.Var(&table, "table", "`size` of the files that compaction writes")
	flag.Var(&level, "level", "`size` of level 1; each further level is 10 times as large")
	clients := flag.Int("max-clients", 1000, "how many clients may be connected at once")
	web := flag.String("http", "", "`address` of a status page, for example 127.0.0.1:7380; empty for none")
	backups := flag.String("backups", "", "`directory` for the copies that the command BACKUP makes; empty for none")
	flag.Parse()
	if flag.NArg() > 0 {
		return fmt.Errorf("unexpected argument %q", flag.Arg(0))
	}
	opt := &kv.Options{SyncEvery: *every, MemtableSize: int64(mem), CacheSize: int64(cache),
		TableSize: int64(table), LevelSize: int64(level)}
	if mem < 1 || table < 1 || level < 1 || *clients < 1 || *every <= 0 {
		return fmt.Errorf("sizes, -max-clients and -sync-every must be positive")
	}
	if cache == 0 {
		opt.CacheSize = -1
	}
	switch *sync {
	case "always":
	case "interval":
		opt.Sync = kv.SyncInterval
	case "never":
		opt.Sync = kv.SyncNever
	default:
		return fmt.Errorf("-sync must be always, interval or never")
	}

	// Take the signals first: one that arrives during recovery then still leads
	// to an orderly end.
	stop := make(chan os.Signal, 1)
	signal.Notify(stop, os.Interrupt, syscall.SIGTERM)

	db, err := kv.Open(*dir, opt)
	if err != nil {
		return err
	}
	r := db.Stats().Recovery
	if !r.Clean && r.Logs > 0 {
		log.Printf("recovered %d writes from the log in %v, dropped %d bytes of an unfinished write",
			r.Writes, r.Took.Round(time.Microsecond), r.Torn)
	}
	lis, err := net.Listen("tcp", *addr)
	if err != nil {
		db.Close()
		return err
	}
	warn(lis)
	srv := server.New(db, server.Config{MaxClients: *clients, Log: log.Default(), Backups: *backups})
	if *web != "" {
		wl, err := net.Listen("tcp", *web)
		if err != nil {
			lis.Close()
			db.Close()
			return err
		}
		warn(wl)
		page := &http.Server{Handler: srv.StatusHandler(), ReadTimeout: 10 * time.Second, WriteTimeout: 10 * time.Second,
			MaxHeaderBytes: 16 << 10}
		defer page.Close()
		go page.Serve(wl)
		log.Printf("status page at http://%v/", wl.Addr())
	}
	done := make(chan error, 1)
	go func() { done <- srv.Serve(lis) }()
	log.Printf("ready on %v, directory %s, sync %s", lis.Addr(), *dir, *sync)

	select {
	case err = <-done:
	case sig := <-stop:
		log.Printf("%v: closing", sig)
		signal.Stop(stop) // a second signal ends the program at once
		srv.Shutdown(5 * time.Second)
	}
	if cerr := db.Close(); err == nil {
		err = cerr
	}
	return err
}

func warn(lis net.Listener) {
	if tcp, ok := lis.Addr().(*net.TCPAddr); ok && !tcp.IP.IsLoopback() {
		log.Printf("warning: %v can be reached from other machines, and there is no password and no encryption", tcp)
	}
}

// size is a flag such as 512KiB, 16MiB or 1GiB.
type size int64

var units = []struct {
	name  string
	bytes int64
}{{"GiB", 1 << 30}, {"MiB", 1 << 20}, {"KiB", 1 << 10}, {"", 1}}

func (s *size) String() string {
	for _, u := range units {
		if n := int64(*s); n >= u.bytes && n%u.bytes == 0 {
			return strconv.FormatInt(n/u.bytes, 10) + u.name
		}
	}
	return "0"
}

func (s *size) Set(text string) error {
	for _, u := range units {
		if num, ok := strings.CutSuffix(text, u.name); ok {
			n, err := strconv.ParseInt(num, 10, 64)
			if err != nil || n < 0 || n > math.MaxInt64/u.bytes {
				return fmt.Errorf("use a number, or a number with KiB, MiB or GiB")
			}
			*s = size(n * u.bytes)
			return nil
		}
	}
	return nil
}
