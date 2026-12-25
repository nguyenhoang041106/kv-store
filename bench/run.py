#!/usr/bin/env python3
"""Measures kvd and Redis in the same way and writes results/bench.json.

Both servers run on this machine with a fresh database, get the same data and
the same commands from the same client (kvbench), and must keep the same promise:

  always    a write is synced before its reply   (kvd -sync always, appendfsync always)
  interval  a sync every second                  (kvd -sync interval, appendfsync everysec)

Every measurement is repeated, the servers take turns, and the server is
restarted with an empty directory for each repetition.

usage: run.py [--repeat 5] [part ...]      parts: always interval slow recovery big check
"""

import argparse
import json
import os
import platform
import shutil
import signal
import socket
import statistics
import subprocess
import sys
import tempfile
import time

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
KVD = ROOT + "/bin/kvd"
KVBENCH = ROOT + "/bin/kvbench"
PORT = 7390
sys.path.insert(0, ROOT + "/tests/crash")
from respclient import Client, ServerError  # noqa: E402

TICK = os.sysconf("SC_CLK_TCK")

# op, clients, pipeline
WRITES = [("set", 1, 1), ("set", 50, 1), ("set", 50, 16)]
READS = [("get", 1, 1), ("get", 50, 1), ("get", 50, 16), ("mixed", 50, 1)]


running = []


def listening():
    with socket.socket() as probe:
        return probe.connect_ex(("127.0.0.1", PORT)) == 0


class Server:
    def __init__(self, name, sync, directory, slow_ms=0, keep=False):
        self.name, self.dir = name, directory
        if not keep:
            shutil.rmtree(directory, ignore_errors=True)
            os.makedirs(directory)
        if name == "kvd":
            cmd = [KVD, "-dir", directory + "/db", "-addr", "127.0.0.1:%d" % PORT, "-sync", sync]
        else:
            cmd = ["redis-server", "--port", str(PORT), "--dir", directory, "--save", "", "--appendonly", "yes",
                   "--appendfsync", {"always": "always", "interval": "everysec"}[sync]]
        if slow_ms:
            cmd = ["strace", "-f", "--seccomp-bpf", "-qq", "-o", "/dev/null", "-e", "trace=fdatasync,fsync",
                   "-e", "inject=fdatasync,fsync:delay_exit=%d" % (slow_ms * 1000)] + cmd
        if listening():
            raise SystemExit("port %d is in use" % PORT)
        self.log = open(directory + "/log", "ab")
        self.proc = subprocess.Popen(cmd, stdout=self.log, stderr=self.log, start_new_session=True)
        running.append(self)
        start = time.time()
        while True:
            try:
                Client(PORT).do("PING")
                break
            except (OSError, ServerError):  # not listening yet, or Redis is still loading
                if self.proc.poll() is not None or time.time() > start + 60:
                    raise SystemExit(name + " does not start")
                time.sleep(0.002)

    def cpu(self):
        with open("/proc/%d/stat" % self.proc.pid) as f:
            v = f.read().rsplit(")", 1)[1].split()
        return (int(v[11]) + int(v[12])) / TICK

    def memory(self):
        with open("/proc/%d/status" % self.proc.pid) as f:
            for line in f:
                if line.startswith("VmRSS"):
                    return int(line.split()[1]) * 1024

    def stop(self, how=signal.SIGKILL):
        os.killpg(self.proc.pid, how)
        self.proc.wait()
        end = time.time() + 10
        while listening() and time.time() < end:  # with strace, the server itself may take a little longer to end
            time.sleep(0.01)
        self.log.close()
        running.remove(self)


def bench(*args):
    out = subprocess.run([KVBENCH, "-addr", "127.0.0.1:%d" % PORT, "-json"] + [str(a) for a in args],
                         capture_output=True, text=True)
    if out.returncode:
        raise SystemExit("kvbench: " + out.stderr)
    return json.loads(out.stdout)


def size(directory):
    return sum(os.path.getsize(os.path.join(d, f)) for d, _, fs in os.walk(directory) for f in fs if f != "log")


def compare(work, sync, works, repeat, seconds, slow_ms=0, keys=1000000):
    rows = {}
    for r in range(repeat):
        for name in ("kvd", "redis") if r % 2 == 0 else ("redis", "kvd"):
            s = Server(name, sync, work, slow_ms)
            try:
                rows.setdefault((name, "load", 50, 100), []).append(
                    dict(bench("-op", "load", "-pipeline", 100, "-keys", keys), cpu_us=0))
                for op, clients, pipeline in works:
                    before = s.cpu()
                    x = bench("-op", op, "-clients", clients, "-pipeline", pipeline, "-time", "%gs" % seconds,
                              "-warm", "0.3s", "-keys", keys, "-seed", r + 1)
                    if x["missing"]:
                        raise SystemExit("%s: %d keys are missing" % (name, x["missing"]))
                    # With strace the process is strace, so there is nothing to report.
                    x["cpu_us"] = 0 if slow_ms else (s.cpu() - before) / x["ops"] * 1e6 * seconds / (seconds + 0.3)
                    rows.setdefault((name, op, clients, pipeline), []).append(x)
            finally:
                s.stop()
    out = []
    for (name, op, clients, pipeline), xs in rows.items():
        row = dict(server=name, sync=sync, op=op, clients=clients, pipeline=pipeline, repeats=len(xs), slow_ms=slow_ms)
        row["ops_all"] = [round(x["ops_per_second"]) for x in xs]
        for k in ("ops_per_second", "p50_ms", "p99_ms", "p999_ms", "max_ms", "cpu_us"):
            row[k] = round(statistics.median(x[k] for x in xs), 3)
        out.append(row)
        print("%-6s %-8s %-6s %3d clients, pipeline %3d: %8.0f/s (%d to %d), p50 %.3f p99 %.3f ms, cpu %.1f us" % (
            name, sync, op, clients, pipeline, row["ops_per_second"], min(row["ops_all"]), max(row["ops_all"]),
            row["p50_ms"], row["p99_ms"], row["cpu_us"]), flush=True)
    return out


def recovery(work, repeat):
    """Kills kvd with a full log and measures how long the next start takes."""
    out = []
    for keys in (0, 40000, 80000):  # a little later the memory table is full and is written out
        took = []
        for r in range(repeat):
            s = Server("kvd", "always", work)
            if keys:
                bench("-op", "load", "-pipeline", 100, "-keys", keys, "-value", 100)
            log = [int(x.split(":")[1]) for x in subprocess.run(
                ["redis-cli", "-p", str(PORT), "info"], capture_output=True, text=True).stdout.split() if x.startswith("log_bytes")]
            s.stop()
            start = time.time()
            s = Server("kvd", "always", work, keep=True)
            took.append(time.time() - start)
            client = Client(PORT)
            n = sum(1 for _ in client.scan())
            client.close()
            s.stop()
            if n != keys:
                raise SystemExit("%d keys after recovery, not %d" % (n, keys))
        out.append(dict(writes=keys, log_bytes=log[0], ms=round(statistics.median(took) * 1000, 1)))
        print("start after a kill with %d writes in the log (%.1f MB): %.0f ms" % (keys, log[0] / 1e6, out[-1]["ms"]), flush=True)
    return out


def big(work):
    """Loads more data than the block cache holds, and looks at the cost."""
    out = []
    for name in ("kvd", "redis"):
        s = Server(name, "interval", work)
        load = bench("-op", "load", "-pipeline", 100, "-keys", 3000000, "-value", 200)
        update = bench("-op", "set", "-pipeline", 16, "-keys", 3000000, "-value", 200, "-time", "10s")
        get = bench("-op", "get", "-pipeline", 1, "-keys", 3000000, "-value", 200, "-time", "3s")
        row = dict(server=name, load=load["ops_per_second"], update=update["ops_per_second"], update_max_ms=update["max_ms"],
                   get=get["ops_per_second"], get_p99_ms=get["p99_ms"], memory=s.memory())
        if name == "kvd":
            info = dict(x.split(":", 1) for x in subprocess.run(["redis-cli", "-p", str(PORT), "info"], capture_output=True,
                        text=True).stdout.split() if ":" in x)
            user = int(info["user_bytes"])
            written = user + int(info["flushed_bytes"]) + int(info["compacted_bytes"])
            row.update(user_bytes=user, write_amplification=round(written / user, 2), stalls=int(info["stalls"]),
                       stall_ms=int(info["stall_ms"]), compactions=int(info["compactions"]))
        s.stop(signal.SIGTERM)
        row["disk"] = size(work)
        out.append(row)
        print(row, flush=True)
    return out


def check(work, repeat):
    """The same with redis-benchmark, whose authors have no interest in kvd looking good."""
    rows = {}
    for r in range(repeat):
        for name in ("kvd", "redis") if r % 2 == 0 else ("redis", "kvd"):
            s = Server(name, "always", work)
            for op, n in (("set", 200000), ("get", 400000)):
                out = subprocess.run(["redis-benchmark", "-p", str(PORT), "-t", op, "-c", "50", "-n", str(n), "-d", "100", "-r", "1000000",
                                      "--csv"], capture_output=True, text=True).stdout.strip().split("\n")[-1].replace('"', "").split(",")
                if out[0].lower() != op:
                    raise SystemExit("redis-benchmark: " + str(out))
                rows.setdefault((name, op), []).append((float(out[1]), float(out[6])))
            s.stop()
    out = []
    for (name, op), v in rows.items():
        out.append(dict(server=name, op=op, clients=50, pipeline=1, ops_all=[round(x[0]) for x in v],
                        ops_per_second=round(statistics.median(x[0] for x in v)), p99_ms=statistics.median(x[1] for x in v)))
        print(out[-1], flush=True)
    return out


def machine(work):
    def sync_ms():
        fd = os.open(work + "/probe", os.O_CREAT | os.O_WRONLY)
        t = []
        for _ in range(500):
            os.write(fd, b"x" * 200)
            a = time.perf_counter()
            os.fdatasync(fd)
            t.append((time.perf_counter() - a) * 1000)
        os.close(fd)
        os.unlink(work + "/probe")
        return round(statistics.median(t), 3)

    with open("/proc/cpuinfo") as f:
        cpu = next(x.split(":")[1].strip() for x in f if x.startswith("model name"))
    with open("/proc/meminfo") as f:
        memory = int(f.readline().split()[1]) // 1024
    mount = subprocess.run(["findmnt", "-no", "FSTYPE,OPTIONS", "-T", work], capture_output=True, text=True).stdout.split()
    return dict(cpu=cpu, cpus=os.cpu_count(), memory_mb=memory, kernel=platform.release(), file_system=" ".join(mount),
                go=subprocess.run(["go", "version"], capture_output=True, text=True).stdout.split()[2],
                redis=subprocess.run(["redis-server", "--version"], capture_output=True, text=True).stdout.split()[2],
                median_fdatasync_ms=sync_ms(), date=time.strftime("%Y-%m-%d"))


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--repeat", type=int, default=5)
    p.add_argument("--time", type=float, default=2, help="seconds per measurement")
    p.add_argument("--out", default=ROOT + "/results/bench.json")
    p.add_argument("parts", nargs="*", help="which parts to run; the others keep their old results")
    a = p.parse_args()
    parts = a.parts or ["always", "interval", "slow", "recovery", "big", "check"]
    results = {}
    if os.path.exists(a.out):
        with open(a.out) as f:
            results = json.load(f)
    base = tempfile.mkdtemp(prefix="kvbench-")
    work = base + "/work"
    os.mkdir(work)
    try:
        results["machine"] = machine(work)
        print(results["machine"])
        if "always" in parts:
            results["always"] = compare(work, "always", WRITES + READS, a.repeat, a.time)
        if "interval" in parts:
            results["interval"] = compare(work, "interval", WRITES, a.repeat, a.time)
        if "slow" in parts:
            results["slow"] = compare(work, "always", WRITES + [("set", 200, 1)], min(a.repeat, 3), a.time, slow_ms=2, keys=100000)
        if "recovery" in parts:
            results["recovery"] = recovery(work, min(a.repeat, 3))
        if "check" in parts:
            results["check"] = check(work, a.repeat)
        if "big" in parts:
            results["big"] = big(work)
    finally:
        for s in running[:]:
            s.stop()
        shutil.rmtree(base)
    os.makedirs(os.path.dirname(a.out), exist_ok=True)
    with open(a.out, "w") as f:
        json.dump(results, f, indent=1)
        f.write("\n")


if __name__ == "__main__":
    main()
