#!/usr/bin/env python3
"""Reads a database directory without any code of the database.

It was written from docs/format.md and serves as a second opinion: whatever the
server shows after a crash must be what this program finds in the files.

usage: readfiles.py DIRECTORY     prints every key and value
"""

import base64
import json
import os
import re
import struct
import sys

_TABLE = []
for _n in range(256):
    for _ in range(8):
        _n = (_n >> 1) ^ (0x82F63B78 if _n & 1 else 0)
    _TABLE.append(_n)


def crc(start, data):
    c = start ^ 0xFFFFFFFF
    for b in data:
        c = _TABLE[(c ^ b) & 0xFF] ^ (c >> 8)
    return c ^ 0xFFFFFFFF


class Corrupt(Exception):
    pass


def need(cond, what):
    if not cond:
        raise Corrupt(what)


def varint(b, p):
    n = shift = 0
    while True:
        need(p < len(b), "varint runs over the end")
        n |= (b[p] & 0x7F) << shift
        shift += 7
        p += 1
        if b[p - 1] < 0x80:
            return n, p


def u32(b, p):
    return struct.unpack_from("<I", b, p)[0]


def u64(b, p):
    return struct.unpack_from("<Q", b, p)[0]


# Tables


def block(b, off, length):
    data = b[off:off + length]
    need(crc(crc(0, struct.pack("<Q", off)), data) == u32(b, off + length), "block checksum at %d" % off)
    return data


def entries(data):
    count = u32(data, len(data) - 4)
    end = len(data) - 4 - 4 * count
    restarts = {u32(data, end + 4 * i) for i in range(count)}
    p, key, n = 0, b"", 0
    while p < end:
        need((p in restarts) == (n % 16 == 0), "restart points")
        shared, q = varint(data, p)
        more, q = varint(data, q)
        size, q = varint(data, q)
        need(n % 16 != 0 or shared == 0, "restart point shares bytes")
        key = key[:shared] + data[q:q + more]
        q += more
        yield key, data[q:q + size]
        p = q + size
        n += 1
    need(p == end, "entries run over the end")


def bloom_has(bits, key):
    m = 2**64 - 1
    h = 14695981039346656037
    for c in key:
        h = ((h ^ c) * 1099511628211) & m
    h = ((h ^ h >> 30) * 0xBF58476D1CE4E5B9) & m
    h = ((h ^ h >> 27) * 0x94D049BB133111EB) & m
    h ^= h >> 31
    d = (h << 31 | h >> 33) & m
    for i in range(7):
        x = ((h + i * d) & m) % (8 * len(bits))
        if not bits[x // 8] >> x % 8 & 1:
            return False
    return True


def table(path, meta):
    """Returns the versions of a table as (key, sequence number, value or None)."""
    with open(path, "rb") as f:
        b = f.read()
    need(len(b) == meta["size"], "size of " + path)
    foot = len(b) - 64
    need(b[-8:] == b"KVSST\0\0\1", "magic of " + path)
    need(crc(crc(0, struct.pack("<Q", foot)), b[foot:foot + 52]) == u32(b, foot + 52), "footer checksum")
    foff, flen, ioff, ilen, count, deletes = struct.unpack_from("<6Q", b, foot)
    bits = block(b, foff, flen)
    out = []
    expected = 0
    for last, where in entries(block(b, ioff, ilen)):
        off, p = varint(where, 0)
        length, p = varint(where, p)
        need(off == expected, "gap between blocks")
        expected = off + length + 4
        for k, v in entries(block(b, off, length)):
            seq, kind = u64(k, len(k) - 8) >> 8, k[-8]
            need(kind <= 1, "kind")
            out.append((k[:-8], seq, v if kind else None))
        need(k == last, "index key")
    need(expected == foff, "gap before the filter")
    order = [(k, -s) for k, s, _ in out]
    need(all(x < y for x, y in zip(order, order[1:])), "order")
    need(count == len(out) == meta["entries"], "number of entries")
    need(deletes == sum(v is None for _, _, v in out) == meta["deletes"], "number of deletes")
    need(base64.b64decode(meta["smallest"] or "") == out[0][0], "smallest key")
    need(base64.b64decode(meta["largest"] or "") == out[-1][0], "largest key")
    need(all(bloom_has(bits, k) for k, _, _ in out), "filter misses a key")
    return out


# Logs


def log(path, num):
    """Returns the payloads of a log and whether it has an end record."""
    with open(path, "rb") as f:
        b = f.read()
    if len(b) < 32 or b[:8] != b"KVWAL\0\0\1" or crc(0, b[:24]) != u32(b, 24):
        need(len(b) <= 32, "log header")
        return [], False
    need(u64(b, 8) == num, "log number")
    s = crc(0, b[16:24])

    def header(p):
        """Returns length, payload checksum, synced offset and kind, or None."""
        if p + 28 > len(b) or b[p:p + 4] != b"KWAL":
            return None
        if crc(crc(s, struct.pack("<Q", p)), b[p + 8:p + 28]) != u32(b, p + 4):
            return None
        return u32(b, p + 8), u32(b, p + 12), u64(b, p + 16), b[p + 24]

    payloads, p = [], 32
    while p < len(b):
        h = header(p)
        if h:
            length, check, _, kind = h
            data = b[p + 28:p + 28 + length]
            if len(data) == length and crc(s, data) == check:
                p += 28 + length
                if kind == 2:
                    need(p == len(b), "data behind the end record")
                    return payloads, True
                payloads.append(data)
                continue
        q = b.find(b"KWAL", p + 1)
        while q >= 0:
            h = header(q)
            need(not (h and h[2] > p), "a synced record is damaged")
            q = b.find(b"KWAL", q + 1)
        break
    return payloads, False


def batch(data):
    first, count = struct.unpack_from("<QI", data)
    p = 12
    for i in range(count):
        kind = data[p]
        need(kind <= 1, "kind")
        size, p = varint(data, p + 1)
        key = data[p:p + size]
        p += size
        value = None
        if kind == 1:
            size, p = varint(data, p)
            value = data[p:p + size]
            p += size
        yield key, first + i, value
    need(p == len(data), "length of a batch")


def read(directory):
    """Returns the contents of a database as a dictionary."""
    try:
        with open(os.path.join(directory, "MANIFEST"), "rb") as f:
            head, body = f.read().split(b"\n", 1)
    except FileNotFoundError:
        return {}
    need(head == b"kv-manifest %08x" % crc(0, body), "manifest checksum")
    man = json.loads(body)
    need(man["format"] == 1, "format")
    newest = {}

    def add(key, seq, value):
        if key not in newest or newest[key][0] < seq:
            newest[key] = (seq, value)

    for level, tables in enumerate(man["levels"]):
        end = None
        for meta in tables or []:
            versions = table(os.path.join(directory, "%06d.sst" % meta["num"]), meta)
            need(level == 0 or end is None or end < versions[0][0], "tables overlap")
            end = versions[-1][0]
            for v in versions:
                need(v[1] <= man["last_seq"], "sequence number")
                add(*v)
    seq, open_log = man["last_seq"], False
    names = (re.fullmatch(r"(\d{6,})\.wal", n) for n in os.listdir(directory))
    nums = sorted(int(m[1]) for m in names if m and int(m[1]) >= man["log"])
    need(nums and nums[0] == man["log"], "a log is missing")
    for num in nums:
        payloads, ended = log(os.path.join(directory, "%06d.wal" % num), num)
        need(not (payloads and open_log), "a log has lost its end")
        open_log = not ended
        for data in payloads:
            for v in batch(data):
                seq += 1
                need(v[1] == seq, "write %d is missing" % seq)
                add(*v)
    return {k: v for k, (_, v) in newest.items() if v is not None}


if __name__ == "__main__":
    for key, value in sorted(read(sys.argv[1]).items()):
        print(repr(key), repr(value))
