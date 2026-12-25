#!/usr/bin/env python3
"""Shows a limit of the method behind `killtest.py --how power`.

Four threads append to files and call fdatasync; no database is involved. Then
the ext4 file system is shut down without writing back its cache. After mounting
it again, some data is missing although fdatasync had reported success. All such
calls returned after the shutdown had begun, so a program under test must not be
inside a system call at that moment. killtest.py stops the server first.

Needs root. usage: sync_during_shutdown.py [seconds]
"""

import fcntl
import os
import random
import struct
import subprocess
import sys
import tempfile
import threading
import time


def main():
    deadline = time.time() + float(sys.argv[1] if len(sys.argv) > 1 else 20)
    base = tempfile.mkdtemp()
    image, mnt = base + "/image", base + "/mnt"
    os.mkdir(mnt)
    with open(image, "wb") as f:
        f.truncate(128 << 20)
    subprocess.run(["mkfs.ext4", "-q", "-F", image], check=True)

    def mount():
        subprocess.run(["mount", "-o", "loop", image, mnt], check=True)

    def unmount():
        subprocess.run(["umount", mnt], check=True)

    rounds = before = during = 0
    while time.time() < deadline:
        rounds += 1
        mount()
        paths = ["%s/%d-%d" % (mnt, rounds, i) for i in range(4)]
        files = [os.open(p, os.O_CREAT | os.O_WRONLY | os.O_APPEND) for p in paths]
        root = os.open(mnt, os.O_RDONLY)
        for fd in files + [root]:
            os.fsync(fd)
        synced = [(0, 0.0)] * 4  # length reported safe, and when

        def work(i):
            n = 0
            try:
                while True:
                    n += os.write(files[i], b"x" * random.choice((10, 100, 1000, 9000)))
                    os.fdatasync(files[i])
                    synced[i] = (n, time.monotonic())
            except OSError:
                pass

        threads = [threading.Thread(target=work, args=(i,)) for i in range(4)]
        for t in threads:
            t.start()
        time.sleep(random.uniform(0.01, 0.06))
        cut = time.monotonic()
        fcntl.ioctl(root, 0x8004587D, struct.pack("I", 2))
        for t in threads:
            t.join()
        for fd in files + [root]:
            os.close(fd)
        unmount()
        mount()
        for p, (n, when) in zip(paths, synced):
            if os.stat(p).st_size < n:
                if when < cut:
                    before += 1
                else:
                    during += 1
            os.unlink(p)
        unmount()
    print("%d shutdowns" % rounds)
    print("data lost although fdatasync had returned before the shutdown began: %d times" % before)
    print("data lost although fdatasync returned success after it began:        %d times" % during)
    os.unlink(image)
    os.rmdir(mnt)
    os.rmdir(base)


main()
