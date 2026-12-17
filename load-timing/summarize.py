#!/usr/bin/env python3
"""Summarizes the load-timing experiment's measurements as Markdown.

    summarize.py OUT_DIR "HDT_REVS"

Each figure is the median, over the rounds, of a run's median; the range
after it spans the rounds. Times are in microseconds; CPU time, page faults
and context switches are per iteration, for the whole process.
"""

import json
import re
import statistics
import sys
from pathlib import Path

OUT = Path(sys.argv[1])
REVS = [rev[:7] for rev in (sys.argv[2].split() if len(sys.argv) > 2 else [])]
SIDES = {"base": "main", "head": "#61", "fix": "#61 + fix"}
NAN = float("nan")


def median(values):
    values = [v for v in values if v == v]
    return statistics.median(values) if values else NAN


def num(x, digits=1):
    return "–" if x != x else f"{x:.{digits}f}"


def ranged(values, digits=1):
    values = [v for v in values if v == v]
    if not values:
        return "–"
    if len(values) == 1:
        return num(values[0], digits)
    return f"{num(median(values), digits)} ({num(min(values), digits)}–{num(max(values), digits)})"


def change(a, b, digits=1):
    if a != a or b != b:
        return "–"
    percent = f" ({(b - a) / a * 100:+.1f}%)" if a else ""
    return f"{b - a:+.{digits}f}{percent}"


def table(header, rows):
    lines = ["| " + " | ".join(header) + " |", "|" + "---|" * len(header)]
    lines += ["| " + " | ".join(str(cell) for cell in row) + " |" for row in rows]
    return "\n".join(lines)


def results():
    path = OUT / "results.jsonl"
    rows = []
    if path.exists():
        for line in path.read_text().splitlines():
            if line.startswith("{"):
                try:
                    rows.append(json.loads(line))
                except json.JSONDecodeError:
                    pass
    return rows


UNITS = {"ps": 1e-6, "ns": 1e-3, "µs": 1.0, "us": 1.0, "ms": 1e3, "s": 1e6}


def bench_times(text):
    """criterion's middle estimate for each benchmark in its output, in µs."""
    times, name = {}, None
    for line in text.splitlines():
        m = re.match(r"^(\S+?)\s+time:\s+\[(.+)\]", line)
        if m:
            name, spec = m.group(1), m.group(2)
        else:
            m = re.match(r"^\s+time:\s+\[(.+)\]", line)
            if not m:
                m = re.match(r"^(sparql_http\S*)\s*$", line)
                if m:
                    name = m.group(1)
                continue
            spec = m.group(1)
        parts = spec.split()
        if name and len(parts) >= 4:
            times[name] = float(parts[2]) * UNITS.get(parts[3], NAN)
    return times


def benchmark_section():
    runs = {side: [] for side in SIDES}
    for path in sorted(OUT.glob("bench-*-*.txt")):
        side = path.stem.split("-")[1]
        if side in runs:
            runs[side].append(bench_times(path.read_text(errors="replace")))
    names = sorted({name for side in runs.values() for run in side for name in run})
    if not names:
        return "No benchmark results."
    sides = [side for side in SIDES if runs[side]]
    rows = []
    for name in names:
        values = {side: [run.get(name, NAN) for run in runs[side]] for side in sides}
        rows.append([f"`{name}`"] + [ranged(values[side]) for side in sides]
                    + [change(median(values["base"]), median(values[side])) for side in sides if side != "base"])
    return table(["benchmark"] + [SIDES[side] for side in sides]
                 + [f"{SIDES[side]} − main" for side in sides if side != "base"], rows)


def de_section(rows):
    out = []
    configs = [("snapshot", False, "`get_snapshot`, as `inproc_ask`"),
               ("snapshot", True, "`get_snapshot`, with the HTTP server running"),
               ("direct", False, "`HdtAny::open_with_threshold` only, no store or query")]
    for mode, server, title in configs:
        by = {side: [r for r in rows if r["probe"] == "de" and r["label"] == side
                     and r["mode"] == mode and r["server"] == server] for side in SIDES}
        sides = [side for side in SIDES if by[side]]
        if not sides or "base" not in sides:
            continue
        body = []
        for key, label in [("total", "per iteration"), ("open", "open"), ("eval", "ASK and serialize"),
                           ("drop", "drop"), ("total_mean", "per iteration, mean"),
                           ("total_p90", "per iteration, 90th percentile"), ("user_us", "user CPU"),
                           ("sys_us", "system CPU"), ("minflt", "minor faults"),
                           ("vcsw", "voluntary switches"), ("ivcsw", "involuntary switches"),
                           ("threads", "threads")]:
            values = {side: [r[key] for r in by[side]] for side in sides}
            digits = 3 if key in ("minflt", "vcsw", "ivcsw") else (0 if key == "threads" else 1)
            body.append([label] + [ranged(values[side], digits) for side in sides]
                        + [change(median(values["base"]), median(values[side]), digits)
                           for side in sides if side != "base"])
        out.append(f"**{title}**\n\n" + table(
            [""] + [SIDES[side] for side in sides] + [f"{SIDES[side]} − main" for side in sides if side != "base"],
            body))
    cross = {label: [r["total"] for r in rows if r["probe"] == "de" and r["label"] == label
                     and r["mode"] == "snapshot" and not r["server"]]
             for label in ("base", "base-on-head", "head-on-base", "head")}
    if cross["base-on-head"] or cross["head-on-base"]:
        body = [["main", ranged(cross["base"]), ranged(cross["base-on-head"])],
                ["#61", ranged(cross["head-on-base"]), ranged(cross["head"])]]
        out.append("**Each program on each side's HDT file** (`get_snapshot`, per iteration)\n\n"
                   + table(["program", "main's file", "#61's file"], body))
    return "\n\n".join(out) if out else "No de probe results."


def hdt_section(rows):
    out = []
    for mode, title in [("plain", "one thread"), ("pool", "after starting rayon's pool")]:
        body, first = [], None
        for rev in REVS + ["fix"]:
            runs = [r for r in rows if r["probe"] == "hdt" and r["label"] == rev and r["mode"] == mode]
            if not runs:
                continue
            total = median([r["total"] for r in runs])
            first = total if first is None else first
            body.append([f"`{rev}`", ranged([r["open"] for r in runs]), ranged([r["drop"] for r in runs]),
                         ranged([r["total"] for r in runs]), change(first, total),
                         num(median([r["user_us"] for r in runs])), num(median([r["sys_us"] for r in runs])),
                         num(median([r["minflt"] for r in runs]), 2), num(median([r["threads"] for r in runs]), 0)])
        if body:
            out.append(f"**hdt's hybrid load, {title}**\n\n" + table(
                ["hdt", "open", "drop", "open and drop", f"vs `{REVS[0]}`", "user CPU", "system CPU",
                 "minor faults", "threads"], body))
    return "\n\n".join(out) if out else "No hdt probe results."


def strace_counts(path):
    calls = {}
    if path.exists():
        for line in path.read_text().splitlines():
            m = re.match(r"^\s*[\d.]+\s+([\d.]+)\s+\d+\s+(\d+)\s+(?:\d+\s+)?(\w+)\s*$", line)
            if m and m.group(3) != "total":
                calls[m.group(3)] = (float(m.group(1)), int(m.group(2)))
    return calls


def strace_section():
    per = {}
    for side in SIDES:
        short, long = strace_counts(OUT / f"strace-{side}-500.txt"), strace_counts(OUT / f"strace-{side}-1500.txt")
        if not short or not long:
            continue
        per[side] = {name: ((long.get(name, (0, 0))[1] - short.get(name, (0, 0))[1]) / 1000,
                            (long.get(name, (0, 0))[0] - short.get(name, (0, 0))[0]) / 1000 * 1e6)
                     for name in set(short) | set(long)}
    if len(per) < 2:
        return "No strace results."
    sides = [side for side in SIDES if side in per]
    names = sorted({name for side in per.values() for name, (calls, _) in side.items() if abs(calls) >= 0.01})
    body = [[f"`{name}`"] + [num(per[side].get(name, (0, 0))[0], 2) for side in sides]
            + [num(per[side].get(name, (0, 0))[1], 2) for side in sides] for name in names]
    body.append(["total"] + [num(sum(c for c, _ in per[side].values()), 2) for side in sides]
                + [num(sum(t for _, t in per[side].values()), 2) for side in sides])
    return ("System calls per `get_snapshot` iteration, under strace (which slows each call down)\n\n"
            + table(["call"] + [f"{SIDES[side]} calls" for side in sides] + [f"{SIDES[side]} µs" for side in sides], body))


def perf_section():
    out = []
    for side, name in SIDES.items():
        parts = []
        for kind, limit in [("stat", 40), ("stat-hw", 40), ("report", 45), ("threads", 25), ("callers", 120)]:
            path = OUT / f"perf-{kind}-{side}.txt"
            if path.exists():
                lines = [line for line in path.read_text(errors="replace").splitlines()
                         if line.strip() and not line.startswith("#")]
                parts.append(f"perf {kind}:\n" + "\n".join(lines[:limit]))
        if parts:
            text = "\n\n".join(parts)
            out.append(f"<details><summary>perf, {name}</summary>\n\n```text\n{text}\n```\n\n</details>")
    return "\n\n".join(out) if out else "No perf results."


def main():
    rows = results()
    system = OUT / "system.txt"
    cpu = ""
    if system.exists():
        m = re.search(r"Model name:\s*(.+)", system.read_text(errors="replace"))
        cpu = m.group(1).strip() if m else ""
    sections = [
        f"## Load timing on {cpu or 'this runner'}",
        "main is f2d23f3; #61 is this pull request's base; #61 + fix is #61 with "
        "load-timing/hdt-decode-from-map.patch applied to its hdt. Figures are medians over the rounds, "
        "with the rounds' range in parentheses; times in µs. CPU time, faults and switches are per "
        "iteration, for the whole process.",
        "### The benchmark, as CI runs it (`sparql_http_overhead`)",
        benchmark_section(),
        "### de's loads, phase by phase",
        de_section(rows),
        "### hdt's loads, per hdt commit (all on #61's HDT file)",
        hdt_section(rows),
        "### System calls",
        strace_section(),
        "### perf",
        perf_section(),
    ]
    errors = OUT / "errors.txt"
    if errors.exists() and errors.read_text().strip():
        sections += ["### Errors", "```text\n" + errors.read_text(errors="replace")[-3000:] + "\n```"]
    print("\n\n".join(sections))


if __name__ == "__main__":
    main()
