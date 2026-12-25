#!/usr/bin/env python3
"""Fills a real, small file system until the server runs out of space.

Checks that writes then fail with an error, reads still work, no acknowledged
write is lost, and the database works again after a restart with more space.
Several clients write at once, in every sync mode. Needs root (it mounts a tmpfs, so this is about space, not about power cuts).
"""

import os
import shutil
import subprocess
import sys
import tempfile
import threading

from killtest import Server
from respclient import Client, ServerError


CLIENTS = 6


def fill(port, attempt, who, kept, unsure, errors):
    """Writes until the server reports an error."""
    client = Client(port)
    for n in range(100000):
        key, value = b"%d-%d-%06d" % (attempt, who, n), os.urandom(500)
        try:
            client.do("SET", key, value)
        except ServerError as e:
            unsure.add(key)
            errors.append(str(e))
            return
        kept[key] = value  # threads never share a key


def run(sync):
    base = tempfile.mkdtemp(prefix="kvfull-")
    subprocess.run(["mount", "-t", "tmpfs", "-o", "size=6m", "tmpfs", base], check=True)
    server = None
    try:
        for attempt in range(1, 4):
            server = Server(base + "/db", sync)
            port = server.wait_ready()
            assert port, "does not start: " + "".join(server.lines)
            kept, unsure, errors = dict(Client(port).scan()), set(), []
            before = len(kept)
            threads = [threading.Thread(target=fill, args=(port, attempt, w, kept, unsure, errors)) for w in range(CLIENTS)]
            for t in threads:
                t.start()
            for t in threads:
                t.join()
            assert len(errors) == CLIENTS, "the disk never filled up"
            client = Client(port)
            assert dict(client.scan()) == kept, "wrong contents while the disk is full"
            try:
                client.do("SET", "x", "y")
                raise SystemExit("a write succeeded after the failure")
            except ServerError:
                pass
            server.kill()
            print("%s, attempt %d: %d writes acknowledged, then: %s" % (sync, attempt, len(kept) - before, errors[0]))

            subprocess.run(["mount", "-o", "remount,size=%dm" % (6 + 6 * attempt), base], check=True)
            server = Server(base + "/db", sync)
            port = server.wait_ready()
            assert port, "does not start with more space: " + "".join(server.lines)
            # The writes that failed may or may not be there.
            found = {k: v for k, v in Client(port).scan() if k not in unsure}
            assert found == kept, "wrong contents after the restart"
            server.kill()
            server = None
        print("ok: %d acknowledged writes are all there" % len(kept))
    finally:
        if server:
            server.kill()
        subprocess.run(["umount", base], check=True)
        shutil.rmtree(base, ignore_errors=True)


for mode in sys.argv[1:] or ("always", "interval", "never"):
    run(mode)
