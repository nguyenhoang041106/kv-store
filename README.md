# kv-store

A durable key-value database in Go. It has a write-ahead log, background
compaction, crash recovery, and a server that speaks a part of the Redis protocol.
Only the standard library is used.

When the server confirms a write, the write is on the disk. The tests check this by
killing the server in the middle of writing, thousands of times, and comparing the
result with a record kept outside of it.

![Status page](docs/images/status-desktop-light.png)

## Try it

Needs Go 1.25 or later. Developed and tested on Linux.

```sh
go build -o bin/ ./cmd/...
bin/kvd -dir data -http 127.0.0.1:7380
```

In another terminal, with the included client or with `redis-cli -p 7379`:

```console
$ bin/kvctl do SET name Ada
OK
$ bin/kvctl do GET name
"Ada"
$ bin/kvctl do MSET a 1 b 2 c 3
OK
$ bin/kvctl do RANGE a c
"a"
"1"
"b"
"2"
$ bin/kvctl do INCR visits
1
```

Now kill it and start it again:

```console
$ pkill -9 kvd
$ bin/kvd -dir data -http 127.0.0.1:7380
2026/12/25 02:40:11.120331 recovered 5 writes from the log in 1.1ms, dropped 0 bytes of an unfinished write
2026/12/25 02:40:11.120702 ready on 127.0.0.1:7379, directory data, sync always
```

The status page is at http://127.0.0.1:7380/.

## Use it inside a Go program

```go
db, err := kv.Open("data", nil)

// The write is on disk when Put returns.
err = db.Put([]byte("name"), []byte("Ada"))

// Read and write as one step.
err = db.Update(func(tx *kv.Tx) error {
	old, _, err := tx.Get([]byte("name"))
	if err != nil {
		return err
	}
	tx.Put([]byte("name"), append(old, " Lovelace"...))
	return nil
})

it := db.Scan([]byte("a"), []byte("z")) // from "a" up to, not including, "z"
for it.Next() {
	fmt.Printf("%s = %s\n", it.Key(), it.Value())
}
err = it.Close()
```

[`kv/example_test.go`](kv/example_test.go) is the complete program, with every error checked.
There are also atomic batches, snapshots and online backups.

## What it promises

| `-sync` | A confirmed write survives | |
|---|---|---|
| `always` (default) | a crash of the server and a loss of power | many clients share one sync |
| `interval` | a crash of the server; a loss of power may take the last second | |
| `never` | a crash of the server; a loss of power may take more | |

In every mode, what is left after a crash is all writes up to some point, without
gaps. If synced data is damaged later, the server refuses to start instead of dropping it
silently. There is one exception: damage to what the last sync before a crash wrote looks like an
unfinished write and is dropped, with a line in the server's log
([details](docs/decisions.md#6-the-log-says-how-far-it-was-synced)).

This assumes that the disk keeps what it has confirmed. There is one copy of the
data; nothing here protects against a broken disk.

## How fast is it?

On a virtual machine with 4 CPUs and an unusually fast disk (0.1 ms per sync), 50 clients,
100-byte values, compared with Redis 7.0 under the same promise:

| | kvd | Redis |
|---|--:|--:|
| Writes, each synced | 51,000/s | 49,000/s |
| Writes, each synced, 16 at a time | 167,000/s | 219,000/s |
| Reads | 99,000/s | 141,000/s |
| Reads, 16 at a time | 304,000/s | 505,000/s |

A difference below 20 % is noise. The slowest 1 % of the replies take up to six times as long as
with Redis, and kvd uses two to five times as much processor time per command. It is not a faster
Redis; it is a small database that keeps its data on disk.

[docs/benchmarks.md](docs/benchmarks.md) has all numbers, how they were measured, and why
a real disk will be slower.

## What it does not do

- No password and no encryption. The server listens on this machine only, unless told
  otherwise.
- One machine: no replication and no failover.
- No lists, hashes or expiry times, no compression.
- Never tested with a real loss of power, and never run on Windows or macOS (it
  compiles for both). [docs/testing.md](docs/testing.md) says exactly what was tested.
- It is a project for learning and has never been used in production.

## Documents

- [How it works](docs/how-it-works.md), in plain language, with interview questions
- [Decisions](docs/decisions.md) and what each of them gave up
- [How it is tested](docs/testing.md)
- [Benchmarks](docs/benchmarks.md)
- [Network protocol](docs/protocol.md) and [files on disk](docs/format.md)
- [Progress](PROGRESS.md)

## Tests

```sh
go test ./...                # about 2 minutes
go test -race -short ./...   # with the race detector
sudo tests/crash.sh          # kills the real server, about 10 minutes, Linux only
```

## License

[MIT](LICENSE)
