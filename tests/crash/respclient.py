"""A small client for the server's protocol, written from docs/protocol.md.

It shares no code with the server, so a mistake in the server's own parser
cannot hide itself here.
"""

import socket


class ServerError(Exception):
    pass


def encode(*args):
    out = [b"*%d\r\n" % len(args)]
    for a in args:
        if isinstance(a, str):
            a = a.encode()
        elif isinstance(a, int):
            a = b"%d" % a
        out.append(b"$%d\r\n%s\r\n" % (len(a), a))
    return b"".join(out)


class Client:
    def __init__(self, port, timeout=30):
        self.sock = socket.create_connection(("127.0.0.1", port), timeout=timeout)
        self.sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        self.file = self.sock.makefile("rb", 1 << 16)

    def send(self, data):
        self.sock.sendall(data)

    def receive(self):
        """Reads one reply. Raises ConnectionError if the server is gone."""
        line = self.file.readline()
        if not line.endswith(b"\r\n"):
            raise ConnectionError("connection ended")
        kind, rest = line[:1], line[1:-2]
        if kind == b"+":
            return rest.decode()
        if kind == b"-":
            raise ServerError(rest.decode())
        if kind == b":":
            return int(rest)
        if kind == b"$":
            n = int(rest)
            if n < 0:
                return None
            data = self.file.read(n + 2)
            if len(data) != n + 2:
                raise ConnectionError("connection ended")
            return data[:-2]
        if kind == b"*":
            return [self.receive() for _ in range(int(rest))]
        raise ValueError("bad reply %r" % line)

    def do(self, *args):
        self.send(encode(*args))
        return self.receive()

    def scan(self, start=b"", end=b""):
        """Yields all pairs in [start, end), page by page."""
        while True:
            page = self.do("RANGE", start, end)
            if not page:
                return
            yield from zip(page[::2], page[1::2])
            start = page[-2] + b"\0"

    def close(self):
        self.file.close()
        self.sock.close()
