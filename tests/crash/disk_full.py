#!/usr/bin/env python3
"""Fills a real, small file system until the server runs out of space.

Checks that writes then fail with an error, reads still work, no acknowledged
write is lost, and the database works again after a restart with more space.
Needs root (it mounts a tmpfs, so this is about space, not about power cuts).
"""

import os
import shutil
import subprocess
import tempfile

from killtest import Server
from respclient import Client, ServerError


def main():
    base = tempfile.mkdtemp(prefix="kvfull-")
    subprocess.run(["mount", "-t", "tmpfs", "-o", "size=6m", "tmpfs", base], check=True)
    server = None
    try:
        for attempt in range(1, 4):
            server = Server(base + "/db", "always")
            port = server.wait_ready()
            assert port, "does not start: " + "".join(server.lines)
            client = Client(port)
            kept = dict(client.scan())
            n = 0
            try:
                while n < 100000:
                    key, value = b"%d-%06d" % (attempt, n), os.urandom(500)
                    client.do("SET", key, value)
                    kept[key] = value
                    n += 1
                raise SystemExit("the disk never filled up")
            except ServerError as e:
                error = str(e)
            found = dict(client.scan())
            assert found == kept, "wrong contents while the disk is full"
            try:
                client.do("SET", "x", "y")
                raise SystemExit("a write succeeded after the failure")
            except ServerError:
                pass
            server.kill()
            print("attempt %d: %d writes acknowledged, then: %s" % (attempt, n, error))

            subprocess.run(["mount", "-o", "remount,size=%dm" % (6 + 6 * attempt), base], check=True)
            server = Server(base + "/db", "always")
            port = server.wait_ready()
            assert port, "does not start with more space: " + "".join(server.lines)
            found = dict(Client(port).scan())
            # The write that failed may or may not be there.
            found = {k: v for k, v in found.items() if k != b"%d-%06d" % (attempt, n)}
            assert found == kept, "wrong contents after the restart"
            server.kill()
            server = None
        print("ok: %d acknowledged writes are all there" % len(kept))
    finally:
        if server:
            server.kill()
        subprocess.run(["umount", base], check=True)
        shutil.rmtree(base, ignore_errors=True)


main()
