#!/usr/bin/env python3
"""Kills the real server in the middle of writing, again and again.

This program is the independent record. It sends writes over several connections,
remembers which of them were acknowledged and which were still on their way, ends
the server abruptly, starts it again on the same files, and checks what is there:

  - no acknowledged write is missing;
  - on every connection, the writes that survived are the first n that were sent,
    for some n: nothing is skipped, reordered, made up or half done;
  - a separate reader of the file format (readfiles.py) finds the same contents.

Ways to end it (--how):

  kill     SIGKILL at a random moment. The operating system survives, so this
           tests the program, not the syncing.
  syscall  SIGKILL on entry to a random file-related system call (needs strace).
  power    The server is stopped, the file system is shut down without writing back what it has cached,
           and mounted again. Whatever was not synced is gone, as in a power cut
           (needs root, Linux, a loop device and ext4).

usage: killtest.py --how kill --rounds 100 [--sync always] [--seed 1] [--jobs 4]
"""

import argparse
import collections
import fcntl
import os
import random
import re
import shutil
import signal
import struct
import subprocess
import sys
import tempfile
import threading
import time
from concurrent.futures import ProcessPoolExecutor

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import readfiles  # noqa: E402
from respclient import Client, ServerError, encode  # noqa: E402

CONNECTIONS = 4
KEYS = 300  # per connection
SYNC_EVERY = 0.2


class Failure(Exception):
    pass


# The disk


class Directory:
    """An ordinary directory. Ending the server does not touch its files."""

    def __init__(self, base):
        self.path = os.path.join(base, "db")

    def cut(self):
        pass

    def back(self):
        pass

    def close(self):
        pass


class Volume:
    """A small ext4 file system that can lose everything that was not synced."""

    SHUTDOWN = 0x8004587D  # FS_IOC_GOINGDOWN
    NOLOGFLUSH = 2

    def __init__(self, base):
        self.image = os.path.join(base, "image")
        self.mnt = os.path.join(base, "mnt")
        os.mkdir(self.mnt)
        with open(self.image, "wb") as f:
            f.truncate(256 << 20)
        subprocess.run(["mkfs.ext4", "-q", "-F", self.image], check=True)
        self.path = os.path.join(self.mnt, "db")
        self.mounted = False
        self.back()

    def cut(self):
        fd = os.open(self.mnt, os.O_RDONLY)
        try:
            fcntl.ioctl(fd, self.SHUTDOWN, struct.pack("I", self.NOLOGFLUSH))
        finally:
            os.close(fd)

    def back(self):
        self.close()
        subprocess.run(["mount", "-o", "loop", self.image, self.mnt], check=True)
        self.mounted = True

    def close(self):
        if self.mounted:
            for _ in range(50):
                if subprocess.run(["umount", self.mnt], stderr=subprocess.DEVNULL).returncode == 0:
                    self.mounted = False
                    return
                time.sleep(0.05)
            raise RuntimeError("cannot unmount " + self.mnt)


# The server


class Server:
    def __init__(self, path, sync, inject=None):
        cmd = [os.path.join(HERE, "..", "..", "bin", "kvd"), "-dir", path, "-addr", "127.0.0.1:0", "-sync", sync,
               "-sync-every", "%dms" % (SYNC_EVERY * 1000), "-memtable", "256KiB", "-table", "128KiB", "-level", "512KiB"]
        if inject:
            cmd = ["strace", "-f", "-qq", "-o", "/dev/null", "-e", "trace=" + inject[0],
                   "-e", "inject=%s:signal=KILL:when=%d" % inject] + cmd
        self.proc = subprocess.Popen(cmd, stderr=subprocess.PIPE, start_new_session=True)
        self.lines = []

    def wait_ready(self):
        """Returns the port, or None if the server ended first."""
        for line in self.proc.stderr:
            line = line.decode()
            self.lines.append(line)
            m = re.search(r"ready on 127\.0\.0\.1:(\d+)", line)
            if m:
                return int(m[1])
        self.proc.wait()
        return None

    def freeze(self):
        """Stops the process and waits until no thread is inside a system call.

        A real power cut never lets fdatasync return. The shutdown of a mounted
        ext4 does: a call that overlaps with it can report success although the
        data is dropped (sync_during_shutdown.py shows this without a
        database). So the server is stopped first. Every reply it has sent by
        then must hold.
        """
        if self.proc.poll() is not None:
            return
        os.kill(self.proc.pid, signal.SIGSTOP)
        tasks = "/proc/%d/task" % self.proc.pid

        def state(thread):
            with open("%s/%s/stat" % (tasks, thread)) as f:
                return f.read().rsplit(")", 1)[1].split()[0]

        while any(state(t) not in "TZX" for t in os.listdir(tasks)):
            time.sleep(0.0005)

    def kill(self):
        try:
            os.killpg(self.proc.pid, signal.SIGKILL)  # with strace, if there is one
        except ProcessLookupError:
            pass
        self.proc.wait()
        self.lines += [x.decode() for x in self.proc.stderr]
        self.proc.stderr.close()


# The record


Op = collections.namedtuple("Op", "changes command reply")  # changes: [(key, new value or None)]


class Writer:
    """One connection and the record of what it has sent."""

    def __init__(self, number, rng):
        self.prefix = b"c%d/" % number
        self.rng = rng
        self.base = {}  # what the database held after the last crash
        self.ops = []  # sent since then
        self.acked = []  # times at which the first len(acked) of them were acknowledged
        self.now = {}  # base with all ops applied
        self.error = None

    def make(self):
        r = self.rng
        key = self.prefix + b"%04d" % int(KEYS * r.random() ** 2)
        kind = r.random()
        if kind < 0.6:
            value = b"%d:" % r.getrandbits(40) + b"v" * r.choice((0, 10, 100, 100, 1000, 9000))
            return Op([(key, value)], ("SET", key, value), "OK")
        if kind < 0.8:
            return Op([(key, None)], ("DEL", key), int(key in self.now))
        if kind < 0.9:
            count = self.prefix + b"counter"
            n = int(self.now.get(count, b"0")) + 1
            return Op([(count, b"%d" % n)], ("INCR", count), n)
        # Keys far apart, so that they end up in different tables.
        keys = [self.prefix + b"%04d" % r.randrange(KEYS) for _ in range(5)]
        value = b"batch %d" % r.getrandbits(40)
        return Op([(k, value) for k in keys], sum(((k, value) for k in keys), ("MSET",)), "OK")

    def run(self, port):
        """Writes until the server goes away."""
        try:
            client = Client(port)
        except OSError:
            return
        try:
            while True:
                n = self.rng.choice((1, 1, 1, 5, 50))
                data = []
                for _ in range(n):
                    op = self.make()
                    self.ops.append(op)
                    for k, v in op.changes:
                        if v is None:
                            self.now.pop(k, None)
                        else:
                            self.now[k] = v
                    data.append(encode(*op.command))
                client.send(b"".join(data))
                for op in self.ops[-n:]:
                    got = client.receive()
                    if got != op.reply:
                        raise Failure("%r was answered with %r, expected %r" % (op.command[:2], got, op.reply))
                    self.acked.append(time.monotonic())
        except (OSError, ConnectionError):
            pass
        except (Failure, ServerError) as e:
            self.error = e
        finally:
            try:
                client.close()
            except OSError:
                pass

    def verify(self, found, promised):
        """Checks the keys of this connection. The first `promised` ops must be there.

        Returns how many of them are."""
        have = {k: v for k, v in found.items() if k.startswith(self.prefix)}
        state = dict(self.base)
        wrong = {k for k in state.keys() | have.keys() if state.get(k) != have.get(k)}
        match = 0 if not wrong else None
        for i, op in enumerate(self.ops):
            for k, v in op.changes:
                if v is None:
                    state.pop(k, None)
                else:
                    state[k] = v
                if state.get(k) == have.get(k):
                    wrong.discard(k)
                else:
                    wrong.add(k)
            if not wrong:
                match = i + 1
        where = "connection %s: %d sent, %d acknowledged" % (self.prefix.decode(), len(self.ops), len(self.acked))
        if match is None:
            raise Failure("%s: the contents match no point in time; first wrong keys at the end: %s" %
                          (where, sorted(wrong)[:5]))
        if match < promised:
            raise Failure("%s: LOST WRITES, only the first %d are there, %d were promised" % (where, match, promised))
        self.base, self.ops, self.acked, self.now = have, [], [], dict(have)
        return match


# One database that is crashed many times


SYSCALLS = ("write", "fdatasync", "fsync", "openat", "/rename", "/unlink", "pread64", "close")


def session(args, number, rounds):
    rng = random.Random("%s-%s-%d-%d" % (args.how, args.sync, args.seed, number))
    count = collections.Counter()
    base = tempfile.mkdtemp(prefix="kvcrash-", dir=args.tmp)
    disk = Volume(base) if args.how == "power" else Directory(base)
    writers = [Writer(i, random.Random(rng.random())) for i in range(CONNECTIONS)]
    try:
        for n in range(rounds):
            try:
                one_round(args, rng, disk, writers, count)
            except Failure as e:
                kept = os.path.join(args.tmp or tempfile.gettempdir(), "kvcrash-failed-%d-%d" % (os.getpid(), n))
                shutil.copytree(disk.path, kept)
                return count, "%s, sync %s, seed %d, session %d, round %d: %s (files in %s)" % (
                    args.how, args.sync, args.seed, number, n, e, kept)
        return count, None
    finally:
        disk.close()
        shutil.rmtree(base)


def end(disk, server):
    if isinstance(disk, Volume):
        server.freeze()
        disk.cut()
    server.kill()
    disk.back()


def one_round(args, rng, disk, writers, count):
    inject = None
    if args.how == "syscall":
        name = rng.choice(SYSCALLS)
        inject = (name, 1 + int(200 ** rng.random()) if name == "write" else rng.randint(1, 12))
    server = Server(disk.path, args.sync, inject)
    port = server.wait_ready()
    if port is not None:
        threads = [threading.Thread(target=w.run, args=(port,)) for w in writers]
        for t in threads:
            t.start()
        wait = rng.uniform(0.01, 0.4)
        if inject:  # it should die by itself; give it some time
            try:
                server.proc.wait(3 * wait)
                count["killed at " + name.strip("/")] += 1
            except subprocess.TimeoutExpired:
                count["killed at a random moment"] += 1
        else:
            time.sleep(wait)
        cut = time.monotonic()
        end(disk, server)
        for t in threads:
            t.join()
    else:
        if not inject:
            raise Failure("the server did not start: " + "".join(server.lines[-3:]))
        cut = time.monotonic()
        count["killed at " + name.strip("/")] += 1
        count["killed while starting"] += 1
        end(disk, server)
    count["crashes"] += 1
    for w in writers:
        if w.error:
            raise Failure(str(w.error))

    # Sometimes the next start does not survive either.
    while rng.random() < 0.25:
        server = Server(disk.path, args.sync)
        time.sleep(rng.uniform(0, 0.03))
        end(disk, server)
        ready = any("ready" in x for x in server.lines)
        count["crashes"] += 1
        if not ready:
            count["killed while starting"] += 1

    second = None
    if rng.random() < args.files and os.path.exists(disk.path):
        try:
            second = readfiles.read(disk.path)
        except readfiles.Corrupt as e:
            raise Failure("the second reader reports: %s" % e)

    server = Server(disk.path, args.sync)
    port = server.wait_ready()
    if port is None:
        raise Failure("the server did not start again: " + "".join(server.lines[-3:]))
    m = re.search(r"recovered (\d+) writes .* dropped (\d+) bytes", "".join(server.lines))
    if m:
        count["starts with writes to recover"] += int(m[1]) > 0
        count["starts with an unfinished write"] += int(m[2]) > 0
    client = Client(port)
    found = dict(client.scan())
    client.close()
    if rng.random() < 0.5:
        server.proc.send_signal(signal.SIGTERM)
        if server.proc.wait(20) != 0:
            raise Failure("closing failed: " + "".join(x.decode() for x in server.proc.stderr))
    end(disk, server)
    if second is not None:
        count["compared with the second reader"] += 1
        if second != found:
            raise Failure("the second reader finds other contents than the server")

    for w in writers:
        promised = len(w.acked)
        if args.how == "power" and args.sync != "always":
            # Allowed to be lost: everything since the last sync, which may have
            # taken a moment itself.
            limit = cut - 5 * SYNC_EVERY if args.sync == "interval" else 0
            promised = sum(t < limit for t in w.acked)
        acked, sent = len(w.acked), len(w.ops)
        there = w.verify(found, promised)
        count["writes acknowledged"] += acked
        count["writes on their way when it ended"] += sent - acked
        count["  of those, found afterwards"] += max(0, there - acked)
        if promised < acked:
            count["writes acknowledged but lost, which this mode allows"] += max(0, acked - there)
    extra = [k for k in found if not re.match(rb"c[0-%d]/" % (CONNECTIONS - 1), k)]
    if extra:
        raise Failure("keys that nobody wrote: %r" % extra[:5])


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--how", choices=("kill", "syscall", "power"), default="kill")
    p.add_argument("--sync", choices=("always", "interval", "never"), default="always")
    p.add_argument("--rounds", type=int, default=100)
    p.add_argument("--jobs", type=int, default=4, help="databases tested at the same time")
    p.add_argument("--seed", type=int, default=1)
    p.add_argument("--files", type=float, default=0.2, help="share of rounds that use the second reader")
    p.add_argument("--tmp", help="directory for the databases")
    args = p.parse_args()
    start = time.time()
    total, failures = collections.Counter(), []
    with ProcessPoolExecutor(args.jobs) as pool:
        each = [args.rounds // args.jobs + (i < args.rounds % args.jobs) for i in range(args.jobs)]
        for f in [pool.submit(session, args, i, n) for i, n in enumerate(each) if n]:
            count, failure = f.result()
            total.update(count)
            if failure:
                failures.append(failure)
    print("%s, sync %s: %d rounds in %.0f s" % (args.how, args.sync, args.rounds, time.time() - start))
    for k, v in total.items():
        print("  %7d  %s" % (v, k))
    for f in failures:
        print("FAILED:", f)
    print("ok" if not failures else "%d FAILED" % len(failures))
    sys.exit(bool(failures))


if __name__ == "__main__":
    main()
