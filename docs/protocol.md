# Network protocol

The server speaks a subset of the Redis serialization protocol, version 2, over
TCP. `redis-cli`, `redis-benchmark` and common Redis client libraries can be used
with the commands below. It is not a Redis server: there are no lists, hashes,
expiry times or scripts.

A command is an array of byte strings:

    *3\r\n$3\r\nSET\r\n$1\r\nk\r\n$5\r\nhello\r\n

The five kinds of reply are told apart by their first byte: `+` status, `-`
error, `:` integer, `$` byte string (`$-1` means "nothing"), `*` array.

Keys and values are any bytes. A key may have up to 64 KiB, a value up to 64 MiB,
one command up to 256 MiB.

## Commands

| Command | Reply |
|---|---|
| `GET key` | the value, or nothing |
| `SET key value [NX\|XX]` | `OK`; with `NX` only if the key is new, with `XX` only if it exists, otherwise nothing |
| `DEL key ...` | how many keys existed |
| `EXISTS key ...` | how many of the keys exist |
| `MGET key ...` | array of values, all read at one point in time; an error if they are more than 128 MiB together |
| `MSET key value ...` | `OK`; all or none of the writes survive a crash |
| `INCR key`, `DECR key`, `INCRBY key n`, `DECRBY key n` | the new number |
| `CAS key old new` | 1 if the key held `old` and now holds `new`, otherwise 0; a missing key never matches |
| `RANGE start end [LIMIT n]` | array of key, value, key, value, ... in key order, from `start` (included) to `end` (excluded) |
| `COMPACT` | `OK` when all tables have been merged into one level |
| `BACKUP name` | `OK` when a copy of the database is in the directory `name` under the one given with `-backups` |
| `INFO` | figures about the server as text |
| `PING [text]`, `ECHO text`, `QUIT` | as usual |

`SELECT 0`, `CLIENT`, `COMMAND` and `CONFIG GET` are answered without doing anything,
because client programs send them when they connect. `CONFIG SET` is an error: settings
are given when the server starts.

`RANGE` with an empty `end` goes to the last key. It returns at most 1000 pairs
unless `LIMIT` says otherwise (up to 100,000), and ends early after about 8 MiB.
To read on, start again at the last key plus one zero byte, until the reply is
empty.

`BACKUP` goes on while other clients read and write. The copy holds every write
finished before the command and can be opened as a database (`kvd -dir`). On the
same file system it shares unchanged files with the original through hard links,
so copy it to another disk to be safe from a broken one. `kvctl check` verifies it.

## What a reply promises

With `-sync always`, a reply to a write is sent only when the write is on stable
storage. A read never returns a value that is not. With `-sync interval` and
`-sync never`, the reply means that the operating system has the write: it
survives the end of the server process, but not necessarily a power cut.

An error reply to a write that was accepted but could not be synced means that
the outcome is unknown until the database has been reopened.

A client may send many commands without waiting for replies. They are carried out
in order, and the writes among them share a sync.

## Security

There is no password and no encryption. The server listens on `127.0.0.1` unless
told otherwise, and warns if other machines can reach it.

The one-line form of commands that Redis also accepts is refused. A web page can
make a browser send an HTTP request to a local port; with that form, lines in the
request would be run as commands.

Whoever can connect can also use up the server. A connection may stay open without
sending anything, and `-max-clients` of them keep everybody else out. One command may hold
256 MiB. The limits protect against accidents, not against an attacker.

## Status page

`kvd -http 127.0.0.1:7380` also serves a page with figures about the server, and
the same figures as JSON at `/stats.json`. It answers only `GET` and `HEAD`, shows
no keys or values and cannot change anything. It is off unless asked for.

The page must be opened by address (or `localhost`). A request that names another
host is refused: otherwise a web page could point its own host name at the
server's address and read the figures through a visitor's browser.
