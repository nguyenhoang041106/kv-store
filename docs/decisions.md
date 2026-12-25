# Decisions

Each entry says what was decided, why, and what was given up. Newer entries are
at the end.

## 1. Go, not Rust

A database spends its life in files, locks and background tasks. Go's standard
library covers all of the files and networking needed here, so the project has no
dependencies at all. Its race detector and fuzzer come with the toolchain, and
both are used in the tests. The code is also easier to explain line by line.

Given up: Rust would rule out data races at compile time and has no garbage
collector, so its slowest requests would be more even.

## 2. A log-structured merge tree

Writes go to a log and a sorted table in memory. Full memory tables become
sorted files, which are merged level by level in the background.

The simpler alternative is a hash index over append-only files (the Bitcask
design). It was not chosen because all keys would have to fit in memory and
because it cannot answer "all keys from a to b". A B-tree that is updated in
place would read faster but needs a separate scheme against half-written pages.

Given up: data is written several times over its life (write amplification), and
a read may have to look in several files. Bloom filters skip most of them.

## 3. No write is visible before it is durable

With `sync=always`, a reader never sees a value that a power cut could still take
back. Without this rule, client A could read B's value, act on it, and after a
crash the value would never have existed. The rule costs nothing extra for the
writer, who waits for the disk in any case.

An `Update` that decides not to write also waits until everything it has read is
durable, for the same reason.

## 4. Group commit

One caller syncs the log for everybody who has written in the meantime. A sync
costs about the same for one record as for fifty, so throughput grows with the
number of clients while each of them still waits for its own data to be safe.

## 5. After a failed sync, stop writing

On Linux a failed `fsync` may drop the unwritten data and report success the next
time. Trying again would therefore acknowledge data that is gone. The database
refuses writes from then on, keeps serving reads, and recovers when it is
reopened. A full disk is treated the same way.

## 6. The log says how far it was synced

Every record holds the offset up to which the log was known to be on stable
storage when the record was written. With it, recovery can tell an unfinished
write at the end (drop it, nobody was promised anything) from damage to data that
had been acknowledged (refuse to start). A plain checksum cannot tell the two
apart, and most simple logs silently cut off everything behind the first bad
record.

Limit: the proof is in the *next* record, so it comes one sync late. If the server
crashes and afterwards a record from the last sync (or one written while that sync was
running) is damaged on the disk, nothing behind it shows that it had been synced.
It then looks like an unfinished write, and it and everything after it is dropped. With many
clients or a long pipeline, that can be hundreds of acknowledged writes. After an orderly
stop, the end mark is the proof, and only a log cut off exactly between two
records goes unnoticed. Closing the gap would take a second sync per group, to store "this was
synced" as well. That halves the speed to guard against a crash *and* a damaged disk at once.
The server reports in its log how many bytes it has dropped.

## 7. Recovery writes tables first and commits once

Recovery turns the log into table files, starts an empty log, and then replaces
the manifest. That single replacement is the moment at which recovery takes
effect. A crash before it leaves the old state untouched, so the next start
simply repeats the work.

## 8. The manifest is a small JSON file, replaced as a whole

It is written to a temporary file, synced, renamed over the old one, and the
directory is synced. LevelDB appends changes to a manifest log instead, which
scales to many thousands of files. With 8 MiB tables, a 10 GB database has about
1,300 files and a manifest of roughly 200 KB, written once per flush or
compaction. A file that can be read with any text editor was worth more here.

## 9. A simulated disk for power cuts

Killing a process does not test a power cut: the operating system still has the
data in its cache and writes it out later. `internal/simfs` is a file system in
memory that keeps track of what was synced. After a "cut" it loses some or all of
the rest, in units of 512 bytes, and it treats file names the same way. The same
database code runs on it through a small interface, `internal/vfs`.

It is deliberately harsher than ext4. The tests also run on simulated disks that
ignore syncs and must fail there; otherwise passing would prove nothing.

## 10. The Redis protocol instead of a new one

The protocol is documented, simple to parse and binary safe. More important, it
comes with clients that were written by other people: `redis-cli` and
`redis-benchmark` check the server without sharing any of its code or its
mistakes, and the same benchmark program can run against Redis itself.

Given up: the protocol has no built-in message numbers, so replies must come back
in the order of the commands.

## 11. Replies to writes are held back, not the commands

A session carries out commands as they arrive and collects the replies. Before
anything is sent, it waits once until all writes so far are durable. A pipeline
of 1000 writes therefore costs a few syncs instead of 1000. A read that follows a
write in the same pipeline waits first, so a client always sees its own writes.

## 12. Log writes are grouped in the relaxed modes too

At first only syncs were shared between writers. In the modes without a sync per
write, every command wrote its record to the file on its own, and with pipelining
these modes were slower than the safe one. Now a write to the file is shared in
the same way as a sync. A reply still means that the operating system has the
data, so it survives the end of the process in every mode.

## 13. The crash test is not written in Go

The test that kills the server has its own client and its own reader of the files,
both written in Python from the documents and not from the code. If the server and
the test shared the code for a format, a mistake in it would be on both sides and
cancel out. It also shows that the documents are complete.

## 14. The ext4 test stops the server before it cuts the power

Shutting down the file system during an `fdatasync` can make that call report
success although the data is lost, which a real power cut cannot do. The test
stops all threads outside of system calls first. Given up: a cut in the middle of
a call is only tested on the simulated disk. See [testing.md](testing.md).

## 15. Compared with Redis, under the same promise

A benchmark number means little on its own. Redis with its append-only file is well
known, speaks the same protocol, and offers the same three promises, so one client
program can measure both. It is not the same kind of database: it keeps all data in
memory and is much older. Comparing with a storage engine such as RocksDB would say
more about the engine but would need another client and another language, and would
leave out the server.

The benchmark client is part of this project, which could favour it. The results
were therefore compared with `redis-benchmark`.

## 16. A status page that can only read

The page is off by default and has its own port, so it can be left out of reach
when the database port is not. It is one embedded file without any framework. It
accepts requests by address only; see [protocol.md](protocol.md#status-page).

## 17. Backups through hard links

Table files never change, so a backup only needs a second name for each of them and
a manifest of its own. It takes milliseconds and does not stop writers. The
manifest is written last: a backup that was interrupted cannot be mistaken for a
complete one, because a directory with tables and no manifest is refused.

Given up: the copy is on the same disk until somebody moves it. The command takes a
plain name under a directory chosen at the start, never a path, because clients are
not authenticated.

## 18. A checker for the order of operations

The crash test gives every connection its own keys, which makes its record simple
but misses mistakes between clients. `tests/linear` lets clients share keys and
checks that all replies fit one order. The checker is itself compared with a brute
force search over 20,000 small random histories.

## 19. What was left out

- **Replication and failover.** Doing it right needs a consensus protocol, which is a
  project of its own. Doing it half would promise a safety that is not there.
- **Passwords and encryption.** Without encryption a password travels in the clear. The server
  listens on the local machine only; for access from outside, put a TLS proxy or an SSH tunnel in
  front of it.
- **Compression.** The standard library has nothing fast enough for blocks of 4 KiB.
- **Expiring keys.** Would touch reads, scans, compaction and recovery for a feature that caches
  need more than databases.
- **Parallel compaction.** One merge at a time is much easier to reason about, and in the
  benchmark no write had to wait for it.
