#!/usr/bin/env python3
"""Puts known bugs into a copy of the code and checks that the tests notice.

A crash test that never fails proves little unless it is known to fail when it
should. Each entry below breaks one rule that durability depends on.

usage: mutants.py [--jobs 2] [name ...]     (root is needed for the power column)
"""

import argparse
import concurrent.futures
import os
import shutil
import subprocess
import sys
import tempfile

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)

# name: (file, old text, new text)
MUTANTS = {
    "none (the real code)": None,
    "log is written but never synced": (
        "internal/wal/wal.go",
        "	if err := w.f.Sync(); err != nil {\n		return 0, w.fail(err)\n	}\n	w.mu.Lock()\n	w.synced",
        "	w.mu.Lock()\n	w.synced"),
    "reply is sent before the write is safe": (
        "internal/server/server.go",
        "	c.settle()\n	if len(c.out) == 0 {\n		return nil\n	}",
        "	if len(c.out) == 0 {\n		return nil\n	}\n	c.held = 0\n	defer c.settle()"),
    "a failed sync is ignored": (
        "internal/wal/wal.go",
        "	if err := w.f.Sync(); err != nil {\n		return 0, w.fail(err)\n	}\n	w.mu.Lock()\n	w.synced",
        "	w.f.Sync()\n	w.mu.Lock()\n	w.synced"),
    "a sync after a failed write reports success": (
        "internal/wal/wal.go", "	tag, end, err = w.tag, w.end, w.failed\n", "	tag, end = w.tag, w.end\n"),
    "old log is removed before the manifest is saved": (
        "kv/compact.go",
        "	err = db.install(added, m,",
        "	db.fs.Remove(wal.FileName(db.dir, m.log))\n	err = db.install(added, m,"),
    "table files are not synced": (
        "internal/sstable/writer.go",
        "		w.err = w.f.Sync()", "		w.err = nil"),
    "manifest is overwritten in place": (
        "internal/manifest/manifest.go",
        "	tmp := filepath.Join(dir, tmpName)", "	tmp := filepath.Join(dir, Name)"),
    "rename of the manifest is not synced": (
        "internal/manifest/manifest.go",
        "	return fsys.SyncDir(dir)", "	return nil"),
    "recovery skips the last record": (
        "internal/wal/wal.go",
        "		if err := fn(h.payload); err != nil {",
        "		if h.next == int64(len(b)) {\n			return t, nil\n		}\n		if err := fn(h.payload); err != nil {"),
    "checksum of a record is not compared": (
        "internal/wal/wal.go",
        "		r.payloadOK = base.CRC(salt, r.payload) == binary.LittleEndian.Uint32(h[12:])",
        "		r.payloadOK = true"),
    "swap reads outside its transaction": (
        "internal/server/commands.go",
        "	n := int64(0)\n	return c.update(func(tx *kv.Tx) error {\n		v, exists, err := tx.Get(args[0])\n		if err == nil && exists && bytes",
        "	n := int64(0)\n	v, exists, err := c.s.db.Get(args[0])\n	return c.update(func(tx *kv.Tx) error {\n		if err == nil && exists && bytes"),
    "backup overlooks a flush under way": (
        "kv/compact.go", "m.Len() == 0 && len(imm) > 0", "false && len(imm) > 0"),
    "backup manifest is saved before its files are": (
        "kv/backup.go",
        "	if err := db.fs.SyncDir(dir); err != nil {\n		return err\n	}\n", ""),
    "deletes are dropped too early": (
        "kv/compact.go",
        "k.Kind == base.Delete && deeper != nil && !deeper(k.User)", "k.Kind == base.Delete && deeper != nil"),
}


def run(name, rounds):
    result = {}
    base = tempfile.mkdtemp(prefix="mutant-")
    try:
        code = base + "/code"
        shutil.copytree(ROOT, code, ignore=shutil.ignore_patterns(".git", "bin", "results", "__pycache__"))
        change = MUTANTS[name]
        if change:
            path, old, new = change
            with open(os.path.join(code, path)) as f:
                text = f.read()
            if text.count(old) != 1:
                return name, {"error": "the text to change is not there exactly once in " + path}
            with open(os.path.join(code, path), "w") as f:
                f.write(text.replace(old, new))
        env = dict(os.environ, TMPDIR=base)

        def go(cmd, limit):
            try:
                p = subprocess.run(cmd, cwd=code, env=env, capture_output=True, text=True, timeout=limit)
            except subprocess.TimeoutExpired:
                return "hangs"
            if "[build failed]" in p.stdout or "cannot use" in p.stderr:
                return "DOES NOT BUILD"
            return "passes" if p.returncode == 0 else "FAILS"

        build = subprocess.run(["go", "build", "-o", "bin/", "./cmd/..."], cwd=code, env=env, capture_output=True, text=True)
        if build.returncode:
            return name, {"error": build.stderr}
        result["go test"] = go(["go", "test", "-short", "-count=1", "./..."], 300)
        for how in ("kill", "power") if os.geteuid() == 0 else ("kill",):
            result[how] = go([sys.executable, "tests/crash/killtest.py", "--how", how, "--rounds", str(rounds),
                              "--jobs", "1", "--tmp", base], 300)
        return name, result
    finally:
        shutil.rmtree(base, ignore_errors=True)


def main():
    p = argparse.ArgumentParser(description="Checks that the tests notice known bugs.")
    p.add_argument("--jobs", type=int, default=2)
    p.add_argument("--rounds", type=int, default=60, help="rounds of each crash test")
    p.add_argument("names", nargs="*", help="only bugs whose name contains one of these")
    a = p.parse_args()
    names = [n for n in MUTANTS if not a.names or any(w in n for w in a.names)]
    print("%-50s %-9s %-14s %s" % ("bug", "go test", "killed process", "power cut"))
    missed = 0
    with concurrent.futures.ThreadPoolExecutor(a.jobs) as pool:
        for name, r in pool.map(lambda n: run(n, a.rounds), names):
            if "error" in r:
                print(name, "-", r["error"])
                missed += 1
                continue
            print("%-50s %-9s %-14s %s" % (name, r["go test"], r["kill"], r.get("power", "not run")), flush=True)
            noticed = any(v in ("FAILS", "hangs") for v in r.values())
            if noticed != (MUTANTS[name] is not None):
                missed += 1
    sys.exit(1 if missed else 0)


main()
