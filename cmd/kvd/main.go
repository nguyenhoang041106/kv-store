// Command kvd serves a database over the network.
package main

import (
	"flag"
	"fmt"
	"log"
	"net"
	"os"
	"os/signal"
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
	mem := flag.Int64("memtable", 16, "size of the table in memory in `MiB`")
	cache := flag.Int64("cache", 64, "memory for blocks of table files in `MiB`, 0 for none")
	clients := flag.Int("max-clients", 1000, "how many clients may be connected at once")
	flag.Parse()
	if flag.NArg() > 0 {
		return fmt.Errorf("unexpected argument %q", flag.Arg(0))
	}
	opt := &kv.Options{SyncEvery: *every, MemtableSize: *mem << 20, CacheSize: *cache << 20}
	if *mem < 1 || *cache < 0 || *clients < 1 {
		return fmt.Errorf("-memtable and -max-clients must be at least 1, -cache at least 0")
	}
	if *cache == 0 {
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
	if tcp, ok := lis.Addr().(*net.TCPAddr); ok && !tcp.IP.IsLoopback() {
		log.Printf("warning: %v can be reached from other machines, and there is no password and no encryption", tcp)
	}
	srv := server.New(db, server.Config{MaxClients: *clients, Log: log.Default()})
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
