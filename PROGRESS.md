# Progress

## Milestone 1: storage engine (done)

- Write-ahead log with checksums, group commit and three sync modes.
- Memory table (skip list), table files with bloom filters, block cache.
- Leveled compaction in the background, and `Compact` for all at once.
- Recovery after a crash, `Check` for a full verification.
- Atomic batches, read-modify-write transactions, snapshots, range scans.

Tested:

- Random operations compared with a plain Go map.
- A simulated power cut after each of 18,291 single file operations, and 3,000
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

## Next

- Kill tests with the real program.
- Benchmarks.
- Guide to how it works.
