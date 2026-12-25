# Benchmarks

In short: with every write synced, kvd handles writes from many clients about as
fast as Redis 7.0 does with the same promise. For reads, for long pipelines, and
when syncs are relaxed, Redis is faster, by up to about two times. kvd needs two to
five times as much processor time per command. In return, its data does not have
to fit in memory.

**These numbers come from a virtual machine on which a sync takes 0.07 ms.** That
is far faster than most disks can really do it. Compare the two columns with each
other; do not expect the absolute numbers on another machine.

## How it was measured

| | |
|---|---|
| Machine | virtual machine, 4 virtual CPUs (Intel Xeon, 2.1 GHz), 16 GB memory |
| System | Linux 6.18, ext4 mounted with `nobarrier` |
| One `fdatasync` | 0.07 ms (median of 500) |
| Versions | Go 1.27.5, Redis 7.0.15 |
| Date | 2026-12-25 |

- Client and server share the four CPUs, connected through 127.0.0.1. With many
  clients, a part of what is measured is the client.
- `cmd/kvbench` sends the same commands to both servers. Every key is one of a million,
  chosen at random with equal chance; keys have 13 bytes, values 100 random bytes. All
  keys are loaded first.
- Every row is the median of five runs of two seconds (three for the slow disk). The
  servers take turns, each run starts with an empty directory. The largest difference
  between the fastest and the slowest of five runs was a factor of 1.7, so **differences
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
| write | 1 | 1 | 4,796 | 4,312 | 1.11 | 0.16 / 0.18 | 0.84 / 0.98 | 155 / 75 |
| write | 50 | 1 | 53,462 | 48,291 | 1.11 | 0.84 / 0.91 | 3.33 / 2.41 | 31 / 12 |
| write | 50 | 16 | 197,944 | 251,344 | 0.79 | 3.33 / 3.08 | 15.07 / 6.24 | 10 / 3 |
| read | 1 | 1 | 18,622 | 25,682 | 0.73 | 0.05 / 0.04 | 0.10 / 0.07 | 45 / 20 |
| read | 50 | 1 | 112,611 | 154,302 | 0.73 | 0.32 / 0.30 | 3.03 / 0.73 | 19 / 6 |
| read | 50 | 16 | 333,472 | 549,200 | 0.61 | 1.70 / 1.39 | 14.74 / 2.35 | 9 / 2 |
| half reads, half writes | 50 | 1 | 63,936 | 58,462 | 1.09 | 0.60 / 0.79 | 4.85 / 2.47 | 29 / 10 |

"Pipeline 16" means that each client sends 16 commands at once and then waits for all
replies. The times are for the whole group.

The high p99 of kvd in the read rows is probably the price of its many threads: client and server
both want all four CPUs. The garbage collector is not the reason; switching it off changed
the p99 of the last read row by less than the noise.

## Synced in the background (`-sync interval`)

| Workload | Clients | Pipeline | kvd /s | Redis /s | kvd / Redis | p50 ms, kvd / Redis | p99 ms, kvd / Redis | CPU µs per command, kvd / Redis |
|---|--:|--:|--:|--:|--:|--:|--:|--:|
| write | 1 | 1 | 22,339 | 23,852 | 0.94 | 0.04 / 0.04 | 0.09 / 0.08 | 45 / 24 |
| write | 50 | 1 | 112,254 | 142,014 | 0.79 | 0.31 / 0.34 | 2.56 / 0.74 | 18 / 7 |
| write | 50 | 16 | 202,184 | 377,632 | 0.54 | 2.01 / 1.98 | 23.99 / 5.00 | 9 / 3 |

Here the disk no longer sets the pace, and the cost per command shows. kvd writes
each key into a sorted structure, Redis into a hash table.

## A slower disk

To see what a more ordinary disk does, every sync was made to take 2 ms longer. That is the
region of an SSD without a protected cache.

| Workload | Clients | Pipeline | kvd /s | Redis /s | kvd / Redis | p50 ms, kvd / Redis | p99 ms, kvd / Redis |
|---|--:|--:|--:|--:|--:|--:|--:|
| write | 1 | 1 | 374 | 373 | 1.00 | 2.64 / 2.65 | 3.25 / 3.36 |
| write | 50 | 1 | 9,426 | 9,220 | 1.02 | 5.26 / 5.53 | 7.25 / 6.39 |
| write | 50 | 16 | 132,032 | 110,576 | 1.19 | 5.64 / 7.21 | 15.06 / 8.80 |
| write | 200 | 1 | 34,359 | 43,752 | 0.79 | 5.74 / 4.14 | 8.40 / 8.41 |

With one client, the disk decides everything. With 50, the shared sync shows: 25 times as
many writes per second with twice the waiting time. With 200 clients kvd is behind
again: its clients wait about two syncs, one that is already running and the next one,
while Redis handles all waiting clients in one round.

The delay was added with `strace`, which also slows down the servers a little, and a program with many
threads more than one with few.

## More data than memory for it

3 million keys with 200-byte values, about 640 MB, `-sync interval`. kvd was used with its
default cache of 64 MiB. Load with a pipeline of 100, ten seconds of overwriting random keys with
a pipeline of 16, three seconds of reading, all with 50 clients. One run only.

| | kvd| Redis |
|---|--:|--:|
| Load, writes/s | 249,042 | 550,827 |
| Overwrite, writes/s | 201,003 | 335,075 |
| Longest wait while overwriting, ms | 97 | 27 |
| Read, reads/s | 95,688 | 146,827 |
| Memory, MB | 251 | 907 |
| Disk, MB | 714 | 1,522 |

- Each byte written by a client was written to disk 7.1 times in total: once to the log, once in
  the first table file, and about five times by compaction.
- No write had to wait for compaction in this run. The longest wait shows that this is not the same as
  no waits at all.
- The files of kvd were in the page cache of the operating system, so these reads are not reads from a
  disk. **Reading data that is larger than the machine's memory was not measured.**
- Redis can shrink its file by rewriting it. That was not done here.

## Start after a crash

The server was killed with `SIGKILL`, and the time was taken until the first reply.

| Writes to replay| Log | Time until the first reply |
|--:|--:|--:|
| 0 | 0.0 MB | 8 ms |
| 40,000 | 6.2 MB | 75 ms |
| 80,000 | 12.5 MB | 173 ms |

The log cannot get much longer than this, because it is replaced once the memory table holds
16 MiB. After a normal stop there is nothing to replay. (If compaction is behind, a second full table can be waiting, and the time
doubles.)

## A second opinion

`kvbench` belongs to this project and could favour it by accident. So `redis-benchmark` was used too, with
50 clients, 100-byte values, a million possible keys and every write synced. Median of five:

| redis-benchmark, 50 clients | kvd /s | Redis /s | p99 ms, kvd / Redis |
|---|--:|--:|--:|
| write | 50,378 | 61,312 | 3.00 / 1.97 |
| read | 123,457 | 119,868 | 1.01 / 0.55 |

Two differences from the tables above. For writes, Redis is ahead here, while it is slightly
behind there. Taken together: about equal. For reads, most keys
do not exist in this test, because `redis-benchmark` does not load them first. Finding out that a key is missing is
cheap for kvd, so the table with existing keys is the fairer one.

## What was tuned because of these measurements

At first, `-sync interval` was slower than `always` with pipelining: each write went to the file on
its own. Writes are now grouped in every mode, which took that row from 156,000 to 203,000 per second.

## Do it yourself

```sh
go build -o bin/ ./cmd/...
python3 bench/run.py              # about 12 minutes; needs redis-server and strace
python3 bench/run.py always       # only one part
python3 bench/table.py            # prints the tables on this page
```
