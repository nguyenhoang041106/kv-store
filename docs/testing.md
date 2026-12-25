# How it is tested

The promise under test: once a write is acknowledged with `-sync always`, no
crash of the process and no power cut may lose it, and after a crash the
database holds all writes up to some point and none after it.

## What the tests cover, and what they do not

| Failure | How it is produced | Covered |
| --- | --- | --- |
| The process is killed at a random moment | `SIGKILL` under load | yes |
| The process is killed at an exact system call | `strace` injects `SIGKILL` at the n-th `write`, `fsync`, `rename`, ... | yes |
| The process is killed while it recovers | killed again during the next start | yes |
| Power is lost | a simulated disk in the Go tests; a real ext4 volume that is shut down without writing back its cache | simulated only |
| A write or sync fails, the disk is full | simulated disk; a real, small file system | yes |
| A bit flips in a file that was written | every single bit of a log, every byte of a table and a manifest | noticed, not repaired |
| The disk itself loses data after confirming a sync | | **no** |
| Real loss of power on real hardware | | **no** |
| Windows, macOS | the code is compiled and vetted for them | **not run** |

Killing a process says nothing about power cuts. The operating system keeps
what the process has written and writes it to the disk later, so a database that
never calls `fsync` passes every kill test. The table further down shows exactly
that. The power tests exist for this reason.

They have limits too. The simulated disk can only do what its author thought of.
The ext4 test uses a real kernel, but the volume is a file on the same machine
and no disk loses power. Nobody has pulled a plug.

## Crash tests against the running server

`tests/crash/killtest.py` starts the server, writes to it over four connections,
ends it, starts it again and compares. It is written in Python and shares no
code with the server:

- `respclient.py` is a client written from `docs/protocol.md`.
- `readfiles.py` reads the database files directly, written from
  `docs/format.md`. In a fifth of the rounds its result is compared with what
  the restarted server returns.

The record of what must be there is kept in the memory of the test, which is not
killed. Each connection has its own keys and notes every command it sends and
every reply it gets. After the restart the contents of these keys must equal the
result of the first *n* commands of that connection, where *n* is at least the
number of acknowledged ones. This catches lost writes, writes out of order, half
of an `MSET`, and deleted keys that return.

With `-sync interval` or `-sync never` a power cut may lose the last writes. Then
the test checks that what is lost is only the end, and for `interval` only the
last second (the sync runs every 200 ms in the test).

### How the ext4 test cuts the power

It puts the database on its own ext4 volume and tells the kernel to shut that
file system down without writing anything back (the `FS_IOC_GOINGDOWN` call that
file system developers use in their own tests). After mounting it again, only
synced data is there.

The first version of the test reported lost writes. The cause was the method:
if `fdatasync` overlaps with the shutdown, Linux can let it report success
although the data is dropped. `sync_during_shutdown.py` shows this without any
database. In 309 shutdowns it lost data after a successful `fdatasync` 16 times,
always when the call returned after the shutdown had begun, never when it had
returned before. A real power cut cannot do this, because no call returns from
it. The test now stops the server first (`SIGSTOP`) and waits until no thread is
inside a system call. The price is that this test never cuts the power in the
middle of a call. The simulated disk does.

## Go tests

`go test ./...` takes about two minutes; `-short` takes about 30 seconds.

- **A cut after every operation.** One workload runs on a simulated disk
  (`internal/simfs`) that remembers what was synced and what was not. The test
  repeats it with a power cut after the first file operation, the second, and so
  on, each time with nothing, everything, or a random part of the unsynced data
  surviving, down to single 512-byte sectors.
- **Many cuts in a row.** 3,000 databases go through 8 cuts each, some of them
  during recovery.
- **Concurrent writers and a cut**, with the order of acknowledgements recorded.
- **Against a map.** Random operations, snapshots, iterators, compactions and
  restarts are compared with a plain sorted map.
- **Backups.** The power is cut after every operation of a backup. What is left must either be
  refused or be complete, and the database itself must be untouched.
- **Faults with real threads.** A full disk, a failing or slow sync and a backup during a
  compaction, each with several clients at once. The simulated disk runs everything in one thread
  and cannot show mistakes that need two things to happen at the same time.
- **Damage.** Every flipped bit of a closed log and every changed byte of a table
  or manifest must be reported, never returned as data.
- **Fuzzing** of the readers for logs, tables and network commands
  (`go test -fuzz FuzzRead ./internal/wal`, and so on).

## The order of operations between clients

In the crash tests each connection has its own keys. `tests/linear` does the opposite: eight
clients read, write, delete and swap the same four keys on the real server, which is killed
eight times on the way. All commands and replies are recorded with their start and end.
A checker then looks for one order of all operations that fits every reply and in which
no operation starts before another that had already ended (*linearizability*). A
command without a reply may have happened or not, but only before the restart.

The checker is compared with a plain search through all orders on 20,000 small random histories.
Its first run reported two errors. They were in the test, which had assumed that comparing a
missing key with an empty value succeeds; the documentation of `CAS` now says that it does not.

## The status page

`tests/page.py` opens the page in a real browser engine (Chromium 102, as packaged by Ubuntu) at
1280, 390 and 320 pixels width, light and dark. It checks that nothing is cut off or wider than
the window, that the figures move under load, the tooltip, the table view, the message when the
server is gone, and that there are no errors in the console. It saves pictures, which were also
looked at. Not tested: Firefox, Safari, a real phone, a screen reader.

## Do the tests notice bugs?

`tests/mutants.py` puts one known bug at a time into a copy of the code and runs
the tests on it (40 rounds of each crash test).

| Bug | `go test -short` | Process killed | ext4 shut down |
| --- | --- | --- | --- |
| none | passes | passes | passes |
| log is written but never synced | **fails** | passes | **fails** |
| reply is sent before the write is safe | **fails** | **fails** | **fails** |
| a failed sync is ignored | **fails** | passes | passes |
| a sync after a failed write reports success | **fails** | passes | passes |
| old log is removed before the manifest is saved | **fails** | **fails** | **fails** |
| table files are not synced | **fails** | passes | **fails** |
| manifest is overwritten in place | **fails** | **fails** | **fails** |
| rename of the manifest is not synced | **fails** | passes | passes |
| recovery skips the last record | **fails** | **fails** | **fails** |
| checksum of a record is not compared | **fails** | passes | passes |
| swap reads outside its transaction | **fails** | passes | passes |
| backup overlooks a flush under way | **fails** | passes | passes |
| backup manifest is saved before its files are | **fails** | passes | passes |
| deletes are dropped too early | **fails** | **fails** | **fails** |

The Go tests notice all 14. The crash tests are random, so a bug that rarely shows can pass 40
rounds. Some, like the backup, are not used by them at all. The tests against the real server also
notice fewer because real file systems are kinder than they have to be: ext4 writes a rename to
its journal together with later syncs, for example.

## Running it

```sh
go test ./...                # everything on the simulated disk
go test -race -short ./...   # with the race detector
sudo tests/crash.sh          # all crash tests of the server, about 10 minutes
sudo tests/mutants.py        # the table above
/usr/bin/python3 tests/page.py shots   # needs the package python3-pyqt6.qtwebengine
```

The output of the last full run is in [`results/crash.txt`](../results/crash.txt): 3,900 rounds
with 5,175 crashes. With `-sync always` no acknowledged write was lost; with the other modes only
some of the last ones before a power cut.
