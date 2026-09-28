#!/usr/bin/env python3
"""Resolve merge conflicts in docs/TEST-PARITY.md row-by-row.

For each conflicting block, rows are matched by their eve-test key (first
column). When both sides have a row, the one with more determined cases (matched + eve-only)
wins (ties go to "ours", the PR branch). Rows present on only one side are kept.
"""
import re
import sys

path = sys.argv[1] if len(sys.argv) > 1 else "docs/TEST-PARITY.md"
text = open(path).read()
pattern = re.compile(r"<<<<<<< [^\n]*\n(.*?)=======\n(.*?)>>>>>>> [^\n]*\n", re.S)


def key(line):
    parts = line.split("|")
    return parts[1].strip() if len(parts) > 2 else line


def matched(line):
    """Score a row: determined cases (matched + eve-only); 7-column rows beat 6-column ones."""
    parts = [p.strip() for p in line.split("|")]
    try:
        score = int(parts[4])
    except (IndexError, ValueError):
        return -1
    if len(parts) >= 9:  # | eve | cases | loc | matched | eve-only | status | notes |
        try:
            score += int(parts[5])
        except ValueError:
            pass
        score += 1_000_000
    return score


def resolve(m):
    ours = [l for l in m.group(1).splitlines() if l.strip()]
    theirs = [l for l in m.group(2).splitlines() if l.strip()]
    ours_by = {key(l): l for l in ours}
    theirs_by = {key(l): l for l in theirs}
    order = []
    for l in theirs + ours:
        k = key(l)
        if k not in order:
            order.append(k)
    out = []
    for k in order:
        a, b = ours_by.get(k), theirs_by.get(k)
        if a and b:
            out.append(a if matched(a) >= matched(b) else b)
        else:
            out.append(a or b)
    return "\n".join(out) + "\n"


new, n = pattern.subn(resolve, text)
open(path, "w").write(new)
print(f"resolved {n} conflict block(s)")
