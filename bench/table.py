#!/usr/bin/env python3
"""Prints the tables of docs/benchmarks.md from results/bench.json, so that no number is copied by hand."""

import json
import os
import sys

path = sys.argv[1] if len(sys.argv) > 1 else os.path.join(os.path.dirname(os.path.abspath(__file__)), "../results/bench.json")
with open(path) as f:
    R = json.load(f)

NAMES = {"set": "write", "get": "read", "mixed": "half reads, half writes", "load": "load"}


def number(n):
    return "{:,.0f}".format(n)


def compare(part, cpu=True):
    rows = {}
    for r in R[part]:
        rows.setdefault((r["op"], r["clients"], r["pipeline"]), {})[r["server"]] = r
    print("| Workload | Clients | Pipeline | kvd /s | Redis /s | kvd / Redis | p50 ms, kvd / Redis | p99 ms, kvd / Redis |" +
          (" CPU µs per command, kvd / Redis |" if cpu else ""))
    print("|---|--:|--:|--:|--:|--:|--:|--:|" + ("--:|" if cpu else ""))
    for (op, clients, pipeline), r in rows.items():
        if op == "load":
            continue
        k, o = r["kvd"], r["redis"]
        line = "| %s | %d | %d | %s | %s | %.2f | %.2f / %.2f | %.2f / %.2f |" % (
            NAMES[op], clients, pipeline, number(k["ops_per_second"]), number(o["ops_per_second"]),
            k["ops_per_second"] / o["ops_per_second"], k["p50_ms"], o["p50_ms"], k["p99_ms"], o["p99_ms"])
        print(line + (" %.0f / %.0f |" % (k["cpu_us"], o["cpu_us"]) if cpu else ""))
    print()


print(json.dumps(R["machine"], indent=1), "\n")
for part in ("always", "interval"):
    if part in R:
        print("###", part)
        compare(part)
if "slow" in R:
    print("### slow")
    compare("slow", cpu=False)
if "recovery" in R:
    print("| Writes to replay | Log | Time until the first reply |\n|--:|--:|--:|")
    for r in R["recovery"]:
        print("| %s | %.1f MB | %.0f ms |" % (number(r["writes"]), r["log_bytes"] / 1e6, r["ms"]))
    print()
if "big" in R:
    k, o = R["big"]
    print("| | kvd | Redis |\n|---|--:|--:|")
    for name, key in (("Load, writes/s", "load"), ("Overwrite, writes/s", "update"), ("Longest wait while overwriting, ms", "update_max_ms"),
                      ("Read, reads/s", "get"), ("Memory, MB", "memory"), ("Disk, MB", "disk")):
        a, b = (x[key] / 1e6 if key in ("memory", "disk") else x[key] for x in (k, o))
        print("| %s | %s | %s |" % (name, number(a), number(b)))
    print("\nwrite amplification", k["write_amplification"], "stalls", k["stalls"], "compactions", k["compactions"], "user MB", k["user_bytes"] // 10**6)
if "check" in R:
    v = {(r["server"], r["op"]): r for r in R["check"]}
    print("\n| redis-benchmark, 50 clients | kvd /s | Redis /s | p99 ms, kvd / Redis |\n|---|--:|--:|--:|")
    for op in ("set", "get"):
        k, o = v["kvd", op], v["redis", op]
        print("| %s | %s | %s | %.2f / %.2f |" % (NAMES[op], number(k["ops_per_second"]), number(o["ops_per_second"]), k["p99_ms"], o["p99_ms"]))
spread = max((max(r["ops_all"]) / min(r["ops_all"]), r["server"], r["op"], r["sync"]) for p in ("always", "interval", "slow") if p in R for r in R[p])
print("largest spread between repetitions:", spread)
