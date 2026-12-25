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

Limit: if the damaged record is the very last one of a log that was not closed,
nothing behind it proves that it had been synced. It then looks like an
unfinished write and is dropped.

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
