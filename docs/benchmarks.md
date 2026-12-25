# Benchmarks

In short: with every write synced, kvd handles writes from many clients about as
fast as Redis 7.0 does with the same promise. For reads, for long pipelines, and
when syncs are relaxed, Redis is faster, by up to two and a half times. The slowest 1 % of the
replies take longer with kvd, up to six times as long. It needs two to
five times as much processor time per command. In return, its data does not have
to fit in memory.

**These numbers come from a virtual machine on which a sync takes 0.1 ms or less.** That
is far faster than most disks can really do it. Compare the two columns with each
other; do not expect the absolute numbers on another machine.

## How it was measured

| | |
|---|---|
| Machine | virtual machine, 4 virtual CPUs (Intel Xeon, 2.1 GHz), 16 GB memory |
| System | Linux 6.18, ext4 mounted with `nobarrier` |
| One `fdatasync` | 0.07 to 0.1 ms (medians of 500, measured before each part) |
| Versions | Go 1.27.5, Redis 7.0.15 |
| Date | 2026-12-25 |

- Client and server share the four CPUs, connected through 127.0.0.1. With many
  clients, a part of what is measured is the client.
- `cmd/kvbench` sends the same commands to both servers. Every key is one of a million,
  chosen at random with equal chance; keys have 13 bytes, values 100 random bytes. All
  keys are loaded first.
- Every row is the median of five runs of two seconds (three for the slow disk). The
  servers take turns, each run starts with an empty directory. The largest difference
  between the fastest and the slowest of five runs was a factor of 1.5, so **differences
  below about 20 % mean nothing here**. All single results are in
  [`results/bench.json`](../results/bench.json).
- Redis runs with its append-only file, with no snapshots (`--save ""`), and otherwise with its
  defaults. `-sync always` is compared with `appendfsync always`, and `interval` with
  `everysec`.

`nobarrier` means that the file system does not tell the disk to empty its own cache.
It was set by the owner of the virtual machine and could not be changed. It makes syncs
cheap for both servers.

Redis is a different kind of program: it holds all data in memory, has far more functions, and
runs commands on one thread. The comparison answers "is this in a reasonable range?", not
"which one is better?".

## Every write synced (`-sync always`)

| Workload | Clients | Pipeline | kvd /s | Redis /s | kvd / Redis | p50 ms, kvd / Redis | p99 ms, kvd / Redis | CPU µs per command, kvd / Redis |
|---|--:|--:|--:|--:|--:|--:|--:|--:|
| write | 1 | 1 | 3,880 | 4,568 | 0.85 | 0.19 / 0.17 | 1.22 / 0.86 | 190 / 73 |
| write | 50 | 1 | 51,330 | 49,496 | 1.04 | 0.88 / 0.92 | 3.07 / 2.69 | 34 / 12 |
| write | 50 | 16 | 167,496 | 219,384 | 0.76 | 3.88 / 3.48 | 18.24 / 5.85 | 11 / 3 |
| read | 1 | 1 | 17,937 | 23,908 | 0.75 | 0.05 / 0.04 | 0.12 / 0.08 | 46 / 21 |
| read | 50 | 1 | 99,226 | 140,508 | 0.71 | 0.36 / 0.32 | 3.63 / 0.89 | 22 / 7 |
| read | 50 | 16 | 304,120 | 504,744 | 0.60 | 1.88 / 1.55 | 13.98 / 2.26 | 10 / 2 |
| half reads, half writes | 50 | 1 | 65,923 | 55,172 | 1.19 | 0.61 / 0.83 | 3.17 / 2.32 | 28 / 11 |

"Pipeline 16" means that each client sends 16 commands at once and then waits for all
replies. The times are for the whole group.

The high p99 of kvd in the read rows is probably the price of its many threads: client and server
both want all four CPUs. The garbage collector is not the reason; switching it off changed
the p99 of the last read row by less than the noise.

## Synced in the background (`-sync interval`)

| Workload | Clients | Pipeline | kvd /s | Redis /s | kvd / Redis | p50 ms, kvd / Redis | p99 ms, kvd / Redis | CPU µs per command, kvd / Redis |
|---|--:|--:|--:|--:|--:|--:|--:|--:|
| write | 1 | 1 | 18,920 | 21,488 | 0.88 | 0.05 / 0.04 | 0.11 / 0.09 | 55 / 27 |
| write | 50 | 1 | 104,458 | 136,196 | 0.77 | 0.35 / 0.34 | 2.43 / 0.81 | 19 / 7 |
| write | 50 | 16 | 185,904 | 385,936 | 0.48 | 2.31 / 1.88 | 28.73 / 5.88 | 11 / 3 |

Here the disk no longer sets the pace, and the cost per command shows. kvd writes
each key into a sorted structure, Redis into a hash table.

## A slower disk

To see what a more ordinary disk does, every sync was made to take 2 ms longer. That is the
region of an SSD without a protected cache.

| Workload | Clients | Pipeline | kvd /s | Redis /s | kvd / Redis | p50 ms, kvd / Redis | p99 ms, kvd / Redis |
|---|--:|--:|--:|--:|--:|--:|--:|
| write | 1 | 1 | 358 | 356 | 1.01 | 2.79 / 2.77 | 3.52 / 3.40 |
| write | 50 | 1 | 8,484 | 8,476 | 1.00 | 5.62 / 5.94 | 8.27 / 7.85 |
| write | 50 | 16 | 124,176 | 99,320 | 1.25 | 6.00 / 8.03 | 17.14 / 9.93 |
| write | 200 | 1 | 31,706 | 39,454 | 0.80 | 6.27 / 4.62 | 8.24 / 9.42 |

With one client, the disk decides everything. With 50, the shared sync shows: 25 times as many
writes per second with twice the waiting time. With 200 clients kvd is behind again, probably
because its clients wait for about two syncs, one that is already running and the next one, while
Redis handles all waiting clients in one round.

The delay was added with `strace`, which also slows down the servers a little, and a program with
many threads more than one with few.

## More data than memory for it

3 million keys with 200-byte values, about 640 MB, `-sync interval`. kvd was used with its
default cache of 64 MiB. Load with a pipeline of 100, ten seconds of overwriting random keys with
a pipeline of 16, three seconds of reading, all with 50 clients. One run only.

| | kvd | Redis |
|---|--:|--:|
| Load, writes/s | 198,511 | 496,641 |
| Overwrite, writes/s | 168,690 | 326,022 |
| Longest wait while overwriting, ms | 77 | 28 |
| Read, reads/s | 79,568 | 128,990 |
| Memory, MB | 283 | 911 |
| Disk, MB | 726 | 1,497 |

- Each byte written by a client was written to disk 7.2 times in total: once to the log, once in
  the first table file, and about five times by compaction.
- No write had to wait for compaction in this run. The longest wait shows that this is not the
  same as no waits at all.
- The files of kvd were in the page cache of the operating system, so these reads are not reads
  from a disk. **Reading data that is larger than the machine's memory was not measured.**
- Redis rewrites its file by itself whenever it has doubled. It did so during these runs, as it
  would in normal use. The size depends on when that last happened.

## Start after a crash

The server was killed with `SIGKILL`, and the time was taken until the first reply.

| Writes to replay | Log | Time until the first reply |
|--:|--:|--:|
| 0 | 0.0 MB | 8 ms |
| 40,000 | 6.2 MB | 80 ms |
| 80,000 | 12.5 MB | 203 ms |

A log is replaced once the memory table holds 16 MiB. If writing the tables falls behind, two more
full ones can be waiting, so the worst case with small writes is about three times the last row. A
single huge batch (up to 256 MiB) makes a log longer. After a normal stop there is nothing to
replay.

## A second opinion

`kvbench` belongs to this project and could favour it by accident. So `redis-benchmark` was used
too, with 50 clients, 100-byte values, a million possible keys and every write synced. Median of
five:

| redis-benchmark, 50 clients | kvd /s | Redis /s | p99 ms, kvd / Redis |
|---|--:|--:|--:|
| write | 50,891 | 54,186 | 2.87 / 2.18 |
| read | 117,130 | 123,571 | 1.05 / 0.51 |

Two differences from the tables above. For writes, Redis is slightly ahead here and slightly
behind there. Taken together: about equal. For reads, most keys do not exist in this test, because
`redis-benchmark` does not load them first. Finding out that a key is missing is cheap for kvd, so
the table with existing keys is the fairer one.

## What was tuned because of these measurements

At first, `-sync interval` was slower than `always` with pipelining: each write went to the file
on its own. Writes are now grouped in every mode, which took that row from 156,000 to 203,000 per
second on the same day.

## Do it yourself

```sh
go build -o bin/ ./cmd/...
python3 bench/run.py              # about 12 minutes; needs redis-server and strace
python3 bench/run.py always       # only one part
python3 bench/table.py            # prints the tables on this page
```
