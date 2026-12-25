# Files on disk

A database is a directory:

| File | Content |
|---|---|
| `LOCK` | empty; locked while the database is open |
| `MANIFEST` | which files make up the database |
| `MANIFEST.tmp` | a manifest that was being written; ignored |
| `NNNNNN.wal` | write-ahead log |
| `NNNNNN.sst` | table |

All numbers in files are little-endian. "CRC" is CRC-32C (Castagnoli).
`crc(s, x)` means: continue checksum `s` with the bytes `x`; `crc(0, x)` is the
ordinary checksum of `x`. A varint is the variable-length integer of Protocol
Buffers.

`tests/crash/readfiles.py` is a second reader of these files, written from this
page alone. The crash tests compare it with what the server returns.

## Versions

Every write gets the next *sequence number*, starting at 1. A key with its
sequence number and its kind (0 = delete, 1 = set) is a *version*. Versions are
sorted by key in byte order, and for the same key from new to old. The value of a
key is that of its newest version; if that is a delete, the key does not exist.

A stored version key is the key followed by 8 bytes: `sequence number * 256 +
kind`.

## MANIFEST

One line of text, `kv-manifest ` and the CRC of the rest in 8 hexadecimal digits,
then a JSON object:

- `format`: 1
- `next_file`: higher than the number of every file in use
- `log`: the oldest log that is still needed, 0 in a backup that has none
- `last_seq`: the newest sequence number that is stored in tables
- `levels`: 7 lists of tables with `num`, `size`, `entries`, `deletes`, `old`
  (versions behind a newer one of the same key), and `smallest` and `largest` key
  in base64

Level 0 is ordered from old to new, and its tables may overlap. In every other
level the tables are ordered by key and share no key.

The file is replaced as a whole: write `MANIFEST.tmp`, sync it, rename it, sync
the directory. Files with numbers that the manifest does not mention are leftovers
and are removed at the next start.

## Write-ahead log

A header of 32 bytes:

| Offset | Size | |
|---|---|---|
| 0 | 8 | `KVWAL`, 0, 0, 1 |
| 8 | 8 | number of the file |
| 16 | 8 | random salt |
| 24 | 4 | `crc(0, bytes 0 to 23)` |
| 28 | 4 | 0 |

Then records, one directly after the other:

| Offset | Size | |
|---|---|---|
| 0 | 4 | `KWAL` |
| 4 | 4 | header checksum |
| 8 | 4 | length of the payload |
| 12 | 4 | `crc(S, payload)` |
| 16 | 8 | how far the file was known to be on stable storage when this record was made |
| 24 | 1 | kind: 1 = batch, 2 = end of the log |
| 25 | 3 | 0 |
| 28 | | payload |

`S` is `crc(0, salt)`. The header checksum is `crc(crc(S, offset of the record in
the file as 8 bytes), bytes 8 to 27)`. Because of the salt and the offset, bytes
that merely look like a record, such as a copy of a log stored as a value, are not
taken for one.

The payload of a batch is the sequence number of its first write (8 bytes), the
number of writes (4 bytes), and for each write its kind (1 byte), the length of
the key (varint), the key and, if the kind is 1, the length of the value (varint)
and the value. The writes have consecutive sequence numbers.

### Reading a log

Start with the log that the manifest names and go on with all later ones. Read
records until the end of the file or the first bad one. At a bad record at offset
`x`, search the rest of the file for a good record header that says that the file
was on stable storage beyond `x`:

- If there is one, data that had been acknowledged is damaged. This is corruption.
- If not, the bad record is an unfinished write. Drop it and everything behind it.

An end record is written when a log is full or the database is closed. Nothing may
follow it. A new log is started only after the old one has ended, so a log without
an end record that is followed by a log with records is corruption as well. The
first write in the oldest log must be number `last_seq` + 1, and no number may be
missing.

## Tables

A table is a series of blocks and a footer:

    data block 1 ... data block n, filter, index, footer

Every block is followed by its checksum, `crc(crc(0, offset of the block in the
file as 8 bytes), block)`.

A data block holds sorted entries: three varints (bytes shared with the previous
version key, further bytes of the version key, length of the value), those further
bytes, and the value. At every 16th entry nothing is shared, so that a search can
start there. Behind the entries come the offsets of these restart points (4 bytes
each) and their number (4 bytes).

The index has the same layout. Its keys are the last version keys of the data
blocks, its values the offset and the length of the block as two varints.

The filter is a Bloom filter over the keys: 10 bits per key, 7 probes. For a key,
`h` is its 64-bit FNV-1a hash, mixed as in the last step of SplitMix64 (`h ^= h >>
30; h *= 0xbf58476d1ce4e5b9; h ^= h >> 27; h *= 0x94d049bb133111eb; h ^= h >>
31`). The probes are the bits `h + i * d` (mod 2^64, then mod the number of bits)
for i = 0 to 6, where `d` is
`h` rotated left by 31 bits.

The footer has 64 bytes: offset and length of the filter, offset and length of the
index, number of entries, number of deletes (8 bytes each), 4 zero bytes, a
checksum computed like that of a block over the 52 bytes before it, and `KVSST`,
0, 0, 1.
