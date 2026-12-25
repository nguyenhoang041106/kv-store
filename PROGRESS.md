# Progress

## Milestone 1: storage engine (done)

- Write-ahead log with checksums, group commit and three sync modes.
- Memory table (skip list), table files with bloom filters, block cache.
- Leveled compaction in the background, and `Compact` for all at once.
- Recovery after a crash, `Check` for a full verification.
- Atomic batches, read-modify-write transactions, snapshots, range scans.

Tested:

- Random operations compared with a plain Go map.
- A simulated power cut after each of about 18,000 single file operations, and 3,000
  databases that each go through 8 cuts in a row, some during recovery.
- Failing syncs and a full disk.
- Eight concurrent writers with power cuts; the same under the race detector.

Bugs these tests found, now fixed:

- A read could miss an existing key when another key was inserted right next to
  it at that moment (`memtable.seek` loaded a pointer twice).
- A reader could see half of a batch, because the log record was added before the
  batch was in the memory table.
- `Compact` left overwritten versions behind in the deepest level.
- Closing a database after a disk error marked the log as complete.

## Milestone 2: network server (done)

- `kvd` serves a subset of the Redis protocol, with pipelining and an orderly
  end on SIGTERM. `kvctl` sends commands and verifies a database.
- [docs/protocol.md](docs/protocol.md) lists the commands and what a reply
  promises.

Tested: every command and its errors, long pipelines, many clients at once,
size limits, an HTTP request to the port, shutdown under load; a fuzz test of the
parser; by hand with `redis-cli` and `redis-benchmark`.

## Milestone 3: killing the real program (done)

- `tests/crash/killtest.py` ends the server while four clients write to it: at a
  random moment, at a chosen system call, or by shutting down its ext4 volume.
  The test keeps its own record of what was acknowledged.
- A second reader of the files, in Python, written from
  [docs/format.md](docs/format.md) and compared with the server.
- `tests/mutants.py` plants known bugs. The tests notice all of them.
- `tests/crash/disk_full.py` fills a real file system.
- [docs/testing.md](docs/testing.md) says what this covers and what it does not.

The ext4 test first reported lost writes. That was a flaw in how it cut the
power, not in the database; `tests/crash/sync_during_shutdown.py` shows it without
a database. No bug in the database was found at this stage.

## Milestone 4: benchmarks (done)

- `kvbench` and `bench/run.py` measure kvd and Redis under the same promise.
  Results, method and limits are in [docs/benchmarks.md](docs/benchmarks.md).
- Writes to the log are now grouped in every sync mode. The first measurements had shown
  that the relaxed mode was slower than the safe one.

## Milestone 5: more on top of the core (done)

- A read-only status page, checked in a real browser at desktop and phone widths.
- Online backups that take milliseconds.
- A test that lets clients fight over the same keys while the server is killed, and checks that
  all replies fit one order.

## Milestone 6: guide (done)

- [docs/how-it-works.md](docs/how-it-works.md) in plain language, with interview questions.
- A tested example of how to use the package.

## Milestone 7: independent review (done)

A reviewer who had not seen the project before read the code, wrote a crash test of their own
and tried to break things. What they found, now fixed, each with a test that failed before:

- `BACKUP` could lack confirmed writes if a `COMPACT` or another backup was under way.
- With `-sync interval` or `never`, a sync that waited behind a write that failed (full disk)
  reported success, and confirmed writes could be lost.
- A flush just before the compaction task went to sleep could be missed. With `L0Stall`
  equal to `L0Compact`, writers would then wait forever.
- The reply to a finished command was held back while only a part of the next one had arrived.
- One short `MGET` could make the server build a reply of several gigabytes.
- A failed `INCR` could hold up all other writers for the length of a sync.
- `kvctl check` accepted an empty directory. `CONFIG SET` looked as if it had worked.
- The documents promised too much about damage to the last writes before a crash, and
  had several smaller mistakes.

In the reviewer's crash test, 133 kills with 264,683 confirmed writes, nothing was lost.

## Not done, on purpose

Replication, authentication, encryption, compression, expiry of keys, parallel compaction.
[docs/decisions.md](docs/decisions.md) gives the reasons.
