# How it works

This explains the database in plain language, in the order in which a write
travels through it. No knowledge of databases is needed. Likely interview
questions with short answers are at the end.

## The problem

A key-value database is a dictionary that survives restarts: `SET name Ada`, later
`GET name`. The hard part is one sentence: *when the server says OK, the data is
safe, whatever happens next.*

Three things make that hard:

1. **Writing to a file does not put data on the disk.** The operating system keeps
   it in memory and writes it later. If the power fails before that, it is gone.
   Only a special call, `fsync`, waits until the data is really there, and it is
   slow: from a tenth of a millisecond on a fast drive to ten on a hard disk.
2. **A crash can come at any moment**, also half-way through writing a record.
3. **Changing data in place is dangerous.** If the power fails while a file is
   being overwritten, neither the old nor the new version may be left.

The design answers with two rules: *write down what you are about to do before you
do it*, and *never change a file that is in use; write a new one and switch over
in a single step.*

## A write, step by step

    client ──SET──▶ table in memory ──▶ log file (append, fsync) ──▶ OK to the client
                          │
                          └──when full──▶ sorted file ──merged──▶ larger sorted files

**1. The memory table.** The write goes into a sorted structure in memory (a
*skip list*: a linked list with express lanes). Nobody can see it there yet.

**2. The log.** The same write is appended to a file, the *write-ahead log*. Appending
is the fastest thing a disk can do, and nothing old is touched. Each record has a
checksum, so that a half-written one can be recognised.

**3. The sync.** The server calls `fsync` on the log. Only then does the write become visible to
readers, and only then does the client get its OK.

"Write-ahead" is about the files: a change reaches the log before it reaches a table *file*. In
memory the order is the other way round, which is safe because memory is gone after a crash
anyway, and because the write stays hidden until its log record is on the disk.

One `fsync` per write would allow only a few thousand writes per second. So writers
share: while one sync is running, new writes pile up, and the next sync covers all
of them together. This is *group commit*. It is like a bus: it takes as long with
one passenger as with fifty. Nobody waits for a timer; the next bus leaves when the
last one is back.

**4. The flush.** When the memory table holds 16 MiB, a new one is started, and the
full one is written to a *table file*, sorted by key. Now the log for it is no
longer needed and is deleted.

**5. Compaction.** Table files pile up, and the same key may be in many of them. In
the background, files are merged into new ones, as one would merge sorted stacks of
cards. Old versions of a key are dropped on the way.

The files are arranged in *levels*. Level 0 holds fresh files. Level 1 may hold
64 MiB, level 2 ten times as much, and so on. Inside a level below 0, no two files
have a key in common, so a read needs at most one file per level.

## A read

A read looks from new to old and stops at the first hit: the memory table, a full
one waiting to be written, each file in level 0, then one file per level.

Two things keep this cheap:

- **Bloom filters.** Each file has a small summary that answers "is this key in
  here?" with *certainly not* or *probably*. With 10 bits per key it is wrong about
  once in a hundred times. Most files are skipped without reading their data.
- **A block cache.** Files are read in blocks of about 4 KiB, and recently used
  blocks stay in memory (64 MiB by default).

Each write has a number. A read remembers the newest number at its start and ignores
everything newer. That is a *snapshot*: a long scan sees one moment in time while
writes go on, and nobody waits for anybody.

A delete cannot simply remove the key, because older files still contain it. It
writes a *delete mark* that hides them. The mark is dropped in a merge once no older
file below can hold the key.

## After a crash

A small file, the *manifest*, lists the table files that make up the database and
says which log is still needed. On start the server:

1. reads the manifest,
2. reads the log from there on and puts every write into a memory table,
3. writes that as table files,
4. writes a new manifest and switches over to it.

The switch is a *rename*, which the file system does completely or not at all. If the
power fails during recovery, the old manifest still counts and the next start does it
all again. There is no half-recovered state.

**What if the log ends with garbage?** Usually that is a write that was cut off. Its
client never got an OK, so it can be dropped. But it could also be a damaged disk that
hit data already confirmed. Dropping that silently would be a lie. Therefore every
record notes how far the log had been synced when the record was written. If a later
record proves that the damaged place had been safe on disk, the server refuses to
start and reports corruption. This proof always comes one sync late, so the writes of the very last
sync before a crash are not covered.

**What if `fsync` itself fails?** Then nobody knows what is on the disk. On Linux,
trying again may report success although the data was thrown away. The server stops
taking writes, still answers reads, and says so. This lesson comes from a real problem
that PostgreSQL had in 2018.

## The network side

The server speaks a part of the Redis protocol, so existing Redis tools work with it.
Clients may send many commands without waiting (*pipelining*). The server carries them
out, collects the replies, waits for one sync, and then sends all replies together. So a
thousand piped writes cost a few syncs instead of a thousand.

## How do I know it works?

- **A record that the crash cannot touch.** The test program keeps its own list of what was
  confirmed, kills the server, restarts it, and compares.
- **A simulated disk.** Killing a program does not test a power cut: the operating system
  still has the data. So the tests also run on a simulated disk that forgets everything
  that was not synced, once after every single file operation.
- **Planted bugs.** Fourteen known bugs, such as leaving out the sync, are put into a copy of
  the code one at a time. The tests must notice each one.
- **Checking the order.** Clients fight over the same few keys while the server is killed
  again and again. A checker then searches for one order of all operations that explains
  every reply.

[testing.md](testing.md) also lists what was *not* tested. The most important gap: no real
machine has lost its power.

## Where to look in the code

| Topic | File |
|---|---|
| Path of a write, group commit | [`kv/db.go`](../kv/db.go): `commit`, `settle` |
| Log format and recovery scan | [`internal/wal/wal.go`](../internal/wal/wal.go) |
| Start after a crash | [`kv/open.go`](../kv/open.go): `recover`, `replay` |
| Flush and compaction | [`kv/compact.go`](../kv/compact.go) |
| Switching to new files | [`kv/compact.go`](../kv/compact.go): `install`; [`internal/manifest`](../internal/manifest/manifest.go) |
| Skip list | [`internal/memtable`](../internal/memtable/memtable.go) |
| Table files | [`internal/sstable`](../internal/sstable) |
| Holding back replies | [`internal/server/server.go`](../internal/server/server.go) |
| Simulated disk | [`internal/simfs`](../internal/simfs/simfs.go) |

## Likely interview questions

**What does "durable" mean here, exactly?**
With `-sync always`: after the reply, the write survives a crash of the process and a loss
of power, provided the disk keeps what it confirmed after `fsync`. It does not mean
protection against a broken disk; there is one copy.

**Why a log *and* tables? Is everything not written twice?**
Yes, and more than twice, counting merges. The log makes a single small write safe
quickly. Tables make reading fast. One structure cannot do both well: a sorted file cannot
be appended to in arbitrary order.

**What is write amplification, and how large is it?**
Bytes written to disk per byte the user wrote. The benchmark with 3 million keys has the
measured number ([benchmarks.md](benchmarks.md)). More levels or a smaller ratio between them
shift the cost between writing, reading and space; one of the three always pays.

**Why an LSM tree and not a B-tree?**
A B-tree changes pages in place: good for reading, but random writes, and it needs its own
protection against half-written pages. An LSM tree only writes new files in sequence, which
makes crash safety simpler to reason about. It pays with compaction in the background and
with reads that may look at several files.

**How does group commit avoid making a single client slower?**
It never waits for company. If no sync is running, a write starts one at once. Only writes
that arrive during a sync are collected. A single client gets one sync per write.

**What happens if the power fails between writing a new table and updating the manifest?**
The manifest still names the old files and the log. The new file is unknown to it and is
deleted at the next start. Nothing is lost, because the log is only removed after the new
manifest is safe.

**Why sync the directory after a rename?**
The rename changes the directory, which is data too. Without syncing it, the old name can
come back after a power cut. That happened with one of the planted bugs on the simulated disk.
On ext4 the test did not notice it: an example of relying on luck.

**Why can you not simply retry a failed `fsync`?**
Linux may mark the lost pages as clean after reporting the error once. The retry has nothing
to write and succeeds. The only safe source of truth is what is on the disk, so reopen and
recover.

**How do you tell a torn write from corruption?**
By the sync position stored in each later record, see "After a crash". It is not complete: nothing
comes after the last group of writes before a crash, so damage there looks like a torn write, even
though those clients got their OK. It takes a crash and a damaged disk together to get there.
[Decision 6](decisions.md#6-the-log-says-how-far-it-was-synced) says what closing the gap would
cost.

**What isolation do transactions have?**
Transactions run one at a time (one lock for all writers), so they are serializable. Reads do
not take that lock; they use snapshots. The price is that a slow transaction holds up all
other writers. A database with optimistic checks would do better there.

**Can a client read a value that is then lost in a crash?**
Not with `-sync always`. A write becomes visible to others only once it is synced. Many
systems get this wrong: a reader acts on a value that never officially existed.

**How does a read stay correct while compaction deletes files?**
Each read holds a reference to an unchanging list of files. Compaction puts a new list in
place. A file is deleted only when the last list that contains it is released.

**When may compaction drop a delete mark?**
When no level below the output can contain the key, and no snapshot is old enough to need
what the mark hides. Dropping it too early brings deleted data back; this is one of the
planted bugs.

**What if writes come faster than compaction can work?**
At 12 files in level 0, or two full memory tables, writers have to wait. Slowing them down is better
than reads that get slower and slower, or a full disk. The time spent waiting is on the
status page.

**Why not use memory-mapped files?**
An error while reading or writing a mapped page arrives as a signal in the middle of ordinary
code and is hard to handle, and the operating system decides when changes reach the disk.
With explicit calls, the program knows the order.

**What would you do for a second machine?**
The log is already an ordered list of changes. Send it to a follower, and decide whether OK
waits for it. Automatic failover needs a consensus protocol such as Raft, so that two machines
cannot both believe they are in charge. This project has none of that.

**What are its limits?**
One machine, one writer at a time, no password or encryption, no expiry of keys, no
compression. Merges run one at a time. Values go through every merge, so large values are
expensive. It has never run in production.

**What was the most interesting bug?**
Four good ones to tell:
- *A backup that lacked confirmed data.* A backup first writes the memory table to a file. If
  another command had just started to do that, the memory table was empty, and the backup
  concluded that there was nothing to wait for. 28 of 30 such backups lacked the newest write. All
  tests had passed, because none ran two of these commands at once. A code review found it.
- *A key vanished for a moment.* A search in the skip list read the same pointer twice. Between
  the two reads, another thread inserted a node, and the search skipped a key that was there.
  A test with concurrent writers found it.
- *Relaxed was slower than safe.* With `-sync interval`, each piped command made its own system
  call, while the safe mode grouped them. The benchmark looked wrong, and it was right.
- *The test was wrong, not the database.* The ext4 power test reported lost writes. The cause was
  that Linux can report a successful sync while the file system is being shut down.
  Proving that needed a small program without any database in it.
