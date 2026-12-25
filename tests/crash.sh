#!/bin/sh
# Runs every crash test and writes the output to results/crash.txt.
# Takes about 10 minutes. Needs root, strace and loop devices for all of it.
set -e
cd "$(dirname "$0")/.."
go build -o bin/ ./cmd/...
mkdir -p results
t=tests/crash/killtest.py
{
	for sync in always interval never; do
		python3 $t --how kill --sync $sync --rounds 500 --seed 1001
	done
	for sync in always interval never; do
		python3 $t --how syscall --sync $sync --rounds 500 --seed 1002
	done
	for sync in always interval never; do
		python3 $t --how power --sync $sync --rounds 300 --jobs 3 --seed 1003
	done
	python3 tests/crash/disk_full.py
	python3 tests/crash/sync_during_shutdown.py 20
} | tee results/crash.txt
