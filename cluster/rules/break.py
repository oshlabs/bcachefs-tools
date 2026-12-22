#!/usr/bin/env python3
# SPDX-License-Identifier: GPL-2.0
"""Breaks the rules of a table one at a time, and expects to be caught.

A table lists rules of a core. Each has the edits that break it: a text
that its file has once, and what to put there instead. With a rule broken
a command is run, the table's unit tests or with --sim its simulator, and
the rule is caught when a test fails. A command that passes has not
noticed. One that does not build or does not end says nothing, and the
table is at fault.

    cluster/rules/break.py cluster/rules/voters.json
    cluster/rules/break.py --sim -k 'L[1-4]:' cluster/rules/authority.json

Run it from the top of the tree. It leaves every file as it found it.
"""

import argparse
import json
import os
import re
import signal
import subprocess
import sys


def run(command, timeout):
    proc = subprocess.Popen(command, shell=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
                            start_new_session=True)
    try:
        out, _ = proc.communicate(timeout=timeout)
    except subprocess.TimeoutExpired:
        os.killpg(proc.pid, signal.SIGKILL)
        proc.communicate()
        return "does not end"
    if proc.returncode == 0:
        return "not noticed"
    return "caught" if "test result:" in out else "does not build"


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("table")
    parser.add_argument("--sim", action="store_true", help="run the simulator, not the unit tests")
    parser.add_argument("-k", metavar="REGEX", help="only the rules whose names match")
    parser.add_argument("--timeout", type=int, default=600, metavar="SECONDS", help="for one run of the command")
    args = parser.parse_args()

    with open(args.table) as f:
        table = json.load(f)
    command = table.get("sim" if args.sim else "test")
    if not command:
        sys.exit(f"{args.table} names no command for that")
    rules = [r for r in table["rules"] if not args.k or re.search(args.k, r["name"])]

    sources = {}
    for path in {r["file"] for r in rules}:
        with open(path) as f:
            sources[path] = f.read()
    stale = False
    for r in rules:
        for old, _ in r["edits"]:
            if (count := sources[r["file"]].count(old)) != 1:
                print(f"stale: {r['name']}: {r['file']} has this {count} times:\n{old}", file=sys.stderr)
                stale = True
    if stale:
        sys.exit(2)

    verdicts = {}
    for r in rules:
        path, broken = r["file"], sources[r["file"]]
        for old, new in r["edits"]:
            broken = broken.replace(old, new)
        try:
            with open(path, "w") as f:
                f.write(broken)
            verdict = run(command, args.timeout)
        finally:
            with open(path, "w") as f:
                f.write(sources[path])
        print(f"{verdict:15} {r['name']}", flush=True)
        verdicts[verdict] = verdicts.get(verdict, 0) + 1

    print(", ".join(f"{count} {verdict}" for verdict, count in sorted(verdicts.items())))
    sys.exit(0 if set(verdicts) <= {"caught"} else 1)


if __name__ == "__main__":
    main()
