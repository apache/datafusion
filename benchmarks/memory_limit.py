#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
# SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

"""Run a SQL benchmark suite under memory limits and report which queries fail.

Each query first runs with a limit far above what it needs, to record the peak
reservation of its memory pool. It then runs again with the limit set to each
of `--fractions` of that peak, for each of `--pools` and `--joins`. Limits
relative to the query's own peak put every query under memory pressure, where
one fixed limit leaves most of them with none.

Every run is its own `benchmark_runner` process, so a query that fails does not
end the suite, and the peak RSS is that of one query.

A run is one of:

* `ok`: the query returned as many rows as with the high limit,
* `wrong_rows`: it returned a different number of rows,
* `oom`: it failed with a `ResourcesExhausted` error,
* `disk_full`: a spill filled the disk,
* `timeout`, `crash` or `error`.

For an `oom` run the report gives a cause, from the consumer that asked for
memory and the consumers that held the most when it was refused:

* `cannot spill`: the consumer that failed cannot spill, such as a hash join
  build,
* `starved by consumers that cannot spill`: the consumer can spill, but
  consumers that cannot held most of the pool,
* `sort reservations fill the pool`: the reservations of
  `datafusion.execution.sort_spill_reservation_bytes` held most of the pool, or
  one of them was refused,
* `spill path`: none of the above, so a consumer that can spill failed while
  consumers that can spill held the pool.

The results go to `results.jsonl` in `--output`, one line per run, and the
report to `summary.md`. Running again with the same `--output` skips the runs
that are already there, so remove the directory to start over.

Spill files are limited only by `datafusion.runtime.max_temp_directory_size`
(100 GB by default). A query can spill far more than the size of its data: TPC-DS
q72 with `--joins smj` wrote more than 38 GB at scale factor 1. Point `TMPDIR`
at a volume with room, or leave such queries out with `--queries`.

Example, from the `benchmarks` directory:

    ./memory_limit.py --runner ../target/release/benchmark_runner \\
        --output results/memory_limit/main
"""

import argparse
import json
import os
import re
import statistics
import subprocess
import sys
import tempfile
import time
from collections import Counter, defaultdict
from pathlib import Path

REFERENCE_LIMIT = "64G"
SORT_RESERVATION = "ExternalSorterMerge"
MIB = 1 << 20

FAILED_TO_ALLOCATE = re.compile(
    r"Failed to allocate additional ([\d.]+ \w+) for (.+?) with ([\d.]+ \w+) already allocated"
)
ALLOCATION_FAILED = re.compile(r"Additional allocation failed for (.+?) with top")
HOLDER = re.compile(
    r"^\s+(.+?)#\d+\(can spill: (true|false)\) consumed ([\d.]+) (\w+),", re.M
)
OPERATOR = re.compile(r"^\s*(\w+Exec)\b")
SPILL_COUNT = re.compile(r"\bspill_count=(\d+)")
SPILLED_BYTES = re.compile(r"\bspilled_bytes=([\d.]+) (\w+)")
RSS_MACOS = re.compile(r"^\s*(\d+)\s+maximum resident set size", re.M)
RSS_LINUX = re.compile(r"Maximum resident set size \(kbytes\): (\d+)")

UNITS = {"B": 1, "KB": 1 << 10, "MB": 1 << 20, "GB": 1 << 30, "TB": 1 << 40}


def to_bytes(size, unit):
    return int(float(size) * UNITS[unit])


def consumer_kind(name):
    """The consumer's name without its partition: `ExternalSorter[3]` is `ExternalSorter`."""
    return re.sub(r"\[\d+\]", "", name)


def parse_spills(stdout):
    """Spill count and spilled bytes of each operator type, from the plan the
    runner prints with its metrics."""
    spills = {}
    _, _, plan = stdout.partition("=== Physical plan with metrics ===")
    for line in plan.splitlines():
        operator = OPERATOR.match(line)
        count = SPILL_COUNT.search(line)
        if not (operator and count) or int(count.group(1)) == 0:
            continue
        entry = spills.setdefault(
            operator.group(1), {"spill_count": 0, "spilled_bytes": 0}
        )
        entry["spill_count"] += int(count.group(1))
        size = SPILLED_BYTES.search(line)
        if size:
            entry["spilled_bytes"] += to_bytes(*size.groups())
    return spills


def parse_failure(text):
    """The status of a failed run, and for an `oom` run who asked for memory
    and who held it."""
    failure = {}
    wanted = FAILED_TO_ALLOCATE.search(text)
    failed = ALLOCATION_FAILED.search(text)
    if wanted or failed or "Resources exhausted" in text:
        failure["status"] = "oom"
        if wanted:
            failure["wanted"], consumer, failure["held"] = wanted.groups()
            failure["consumer"] = consumer_kind(consumer)
        elif failed:
            failure["consumer"] = consumer_kind(failed.group(1))
        holders = {}
        for name, can_spill, size, unit in HOLDER.findall(text):
            holder = holders.setdefault(
                consumer_kind(name), {"can_spill": can_spill == "true", "bytes": 0}
            )
            holder["bytes"] += to_bytes(size, unit)
        if holders:
            failure["holders"] = holders
    elif "No space left on device" in text:
        failure["status"] = "disk_full"
    elif "panicked" in text:
        failure["status"] = "crash"
    else:
        failure["status"] = "error"
    errors = [line for line in text.splitlines() if line.startswith("Error")]
    failure["error"] = errors[-1][:1000] if errors else text.strip()[-1000:]
    return failure


def run_query(args, query, limit, pool, join):
    env = dict(os.environ)
    if join == "smj":
        env["DATAFUSION_OPTIMIZER_PREFER_HASH_JOIN"] = "false"
    with tempfile.TemporaryDirectory() as workdir:
        report_path = Path(workdir) / "report.json"
        command = [
            "/usr/bin/time",
            "-l" if sys.platform == "darwin" else "-v",
            os.path.abspath(args.runner),
            args.suite,
            "--query",
            str(query),
            "--iterations",
            "1",
            "--partitions",
            str(args.partitions),
            "--memory-limit",
            str(limit),
            "--mem-pool-type",
            pool,
            # Prints the plan with its metrics, which hold the spill counts
            "--debug",
            "-o",
            str(report_path),
        ]
        start = time.monotonic()
        try:
            proc = subprocess.run(
                command, env=env, capture_output=True, text=True, timeout=args.timeout
            )
            stdout, stderr, returncode = proc.stdout, proc.stderr, proc.returncode
        except subprocess.TimeoutExpired as e:
            stdout, stderr, returncode = e.stdout or "", e.stderr or "", None
            if isinstance(stdout, bytes):
                stdout, stderr = stdout.decode(), (e.stderr or b"").decode()
        wall = time.monotonic() - start
        report = json.loads(report_path.read_text()) if report_path.exists() else {}

    row = {
        "query": query,
        "join": join,
        "pool": pool,
        "limit": limit,
        "wall_s": round(wall, 2),
        "spills": parse_spills(stdout),
    }
    rss = RSS_MACOS.search(stderr)
    if rss:
        row["peak_rss"] = int(rss.group(1))
    elif rss := RSS_LINUX.search(stderr):
        row["peak_rss"] = int(rss.group(1)) * 1024
    case = (report.get("queries") or [{}])[0]
    if case.get("iterations"):
        row["rows"] = case["iterations"][-1]["row_count"]
        row["elapsed_ms"] = round(case["iterations"][-1]["elapsed"], 1)
    if "pool_peak_bytes" in case:
        row["pool_peak"] = case["pool_peak_bytes"]

    if returncode is None:
        row["status"] = "timeout"
    elif returncode == 0:
        row["status"] = "ok"
    else:
        row.update(parse_failure(stderr + stdout))
    return row


def run(args, results_path):
    done = {}
    if results_path.exists():
        for line in results_path.read_text().splitlines():
            row = json.loads(line)
            done[(row["query"], row["join"], row["pool"], row["fraction"])] = row

    with results_path.open("a") as results:
        def record(row, fraction):
            row["fraction"] = fraction
            results.write(json.dumps(row) + "\n")
            results.flush()
            detail = row.get("consumer") or ", ".join(row["spills"]) or ""
            print(
                f"q{row['query']} {row['join']} {row['pool']} "
                f"{fraction or 'reference'}: {row['status']} {detail}",
                flush=True,
            )

        for join in args.joins:
            for query in args.queries:
                reference = done.get((query, join, "greedy", None))
                if reference is None:
                    reference = run_query(args, query, REFERENCE_LIMIT, "greedy", join)
                    record(reference, None)
                peak = reference.get("pool_peak", 0)
                if reference["status"] != "ok" or peak < args.min_peak:
                    continue
                for pool in args.pools:
                    for fraction in args.fractions:
                        if (query, join, pool, fraction) in done:
                            continue
                        row = run_query(args, query, int(peak * fraction), pool, join)
                        if row["status"] == "ok" and row.get("rows") != reference["rows"]:
                            row["status"] = "wrong_rows"
                        record(row, fraction)


def cause(row, can_spill):
    """Why an `oom` run failed. See the module documentation."""
    consumer = row.get("consumer")
    holders = row.get("holders", {})
    if consumer != SORT_RESERVATION and can_spill.get(consumer) is False:
        return "cannot spill"
    total = sum(holder["bytes"] for holder in holders.values())
    unspillable = sum(
        holder["bytes"]
        for kind, holder in holders.items()
        if not holder["can_spill"] and kind != SORT_RESERVATION
    )
    if unspillable * 2 > total:
        return "starved by consumers that cannot spill"
    reserved = holders.get(SORT_RESERVATION, {}).get("bytes", 0)
    refused = consumer == SORT_RESERVATION and row.get("held") == "0.0 B"
    if refused or reserved * 2 > total:
        return "sort reservations fill the pool"
    return "spill path"


def table(out, header, rows):
    out.append("| " + " | ".join(header) + " |")
    out.append("|" + "---|" * len(header))
    out.extend("| " + " | ".join(str(cell) for cell in row) + " |" for row in rows)
    out.append("")


def summarize(rows):
    references = {(r["query"], r["join"]): r for r in rows if r["fraction"] is None}
    limited = [r for r in rows if r["fraction"] is not None]
    joins = sorted({r["join"] for r in rows})
    pools = sorted({r["pool"] for r in limited})
    fractions = sorted({r["fraction"] for r in limited}, reverse=True)
    out = []

    out.append(f"## Reference runs ({REFERENCE_LIMIT} limit)\n")
    body = []
    for join in joins:
        runs = [r for (_, j), r in references.items() if j == join]
        ok = [r for r in runs if r["status"] == "ok"]
        peaks = [r.get("pool_peak", 0) for r in ok] or [0]
        body.append([
            join,
            len(runs),
            len(ok),
            sum(r["rows"] == 0 for r in ok),
            f"{statistics.median(peaks) / MIB:.1f} MB",
            f"{max(peaks) / MIB:.1f} MB",
        ])
    table(out, ["join", "queries", "ok", "zero rows", "median peak", "max peak"], body)

    out.append("## Outcome of the runs under a memory limit\n")
    body = []
    for join in joins:
        for pool in pools:
            for fraction in fractions:
                runs = [
                    r for r in limited
                    if (r["join"], r["pool"], r["fraction"]) == (join, pool, fraction)
                ]
                status = Counter(r["status"] for r in runs)
                ok = [r for r in runs if r["status"] == "ok"]
                slowdown = [
                    r["elapsed_ms"] / references[(r["query"], join)]["elapsed_ms"]
                    for r in ok
                ]
                body.append([
                    join,
                    pool,
                    fraction,
                    len(runs),
                    status["ok"],
                    status["oom"],
                    len(runs) - status["ok"] - status["oom"],
                    sum(bool(r["spills"]) for r in ok),
                    f"{statistics.median(slowdown):.2f}x" if slowdown else "",
                ])
    table(
        out,
        ["join", "pool", "fraction of peak", "runs", "ok", "oom", "other",
         "ok that spilled", "median slowdown"],
        body,
    )

    can_spill = {}
    for row in limited:
        for kind, holder in row.get("holders", {}).items():
            can_spill[kind] = holder["can_spill"]
    ooms = [r for r in limited if r["status"] == "oom"]
    for row in ooms:
        row["cause"] = cause(row, can_spill)

    out.append("## Out-of-memory runs by cause\n")
    configurations = [(join, pool) for join in joins for pool in pools]
    body = []
    for name, count in Counter(r["cause"] for r in ooms).most_common():
        runs = [r for r in ooms if r["cause"] == name]
        by = Counter((r["join"], r["pool"]) for r in runs)
        body.append(
            [name, count]
            + [by[c] for c in configurations]
            + [len({r["query"] for r in runs})]
        )
    table(
        out,
        ["cause", "runs"] + [f"{j}, {p}" for j, p in configurations] + ["queries"],
        body,
    )

    out.append("## Out-of-memory runs by consumer\n")
    body = []
    kinds = Counter((r["cause"], r.get("consumer", "unknown")) for r in ooms)
    for (name, consumer), count in kinds.most_common():
        queries = {
            r["query"] for r in ooms
            if (r["cause"], r.get("consumer", "unknown")) == (name, consumer)
        }
        body.append([name, consumer, count, len(queries)])
    table(out, ["cause", "consumer that failed", "runs", "queries"], body)

    out.append("## Operators that spilled in successful runs\n")
    spilled = defaultdict(lambda: [0, 0, set()])
    succeeded = [r for r in limited if r["status"] == "ok"]
    for row in succeeded:
        for operator, spill in row["spills"].items():
            spilled[operator][0] += 1
            spilled[operator][1] += spill["spilled_bytes"]
            spilled[operator][2].add(row["query"])
    table(
        out,
        ["operator", "runs", "queries", "spilled"],
        [
            [operator, runs, len(queries), f"{size / (1 << 30):.1f} GB"]
            for operator, (runs, size, queries) in sorted(
                spilled.items(), key=lambda item: -item[1][0]
            )
        ],
    )

    over = [r for r in succeeded if r.get("pool_peak", 0) > r["limit"]]
    out.append("## Reservations over the limit\n")
    out.append(
        f"{len(over)} of {len(succeeded)} successful runs reserved more than their limit."
    )
    if over:
        worst = max(over, key=lambda r: r["pool_peak"] / r["limit"])
        out.append(
            f"The largest excess is q{worst['query']} ({worst['join']}, {worst['pool']}, "
            f"{worst['fraction']} of peak): {worst['pool_peak'] / MIB:.1f} MB reserved "
            f"with a limit of {worst['limit'] / MIB:.1f} MB."
        )
    out.append("")

    other = [r for r in rows if r["status"] not in ("ok", "oom")]
    if other:
        out.append("## Other failures\n")
        for row in other:
            out.append(
                f"- q{row['query']} ({row['join']}, {row['pool']}, "
                f"{row['fraction'] or 'reference'}): {row['status']} "
                f"{row.get('error', '')[:200]}"
            )
        out.append("")
    return "\n".join(out)


def query_list(value):
    queries = []
    for part in value.split(","):
        first, _, last = part.partition("-")
        queries += range(int(first), int(last or first) + 1)
    return queries


def main():
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("--runner", required=True, help="path to benchmark_runner")
    parser.add_argument("--output", required=True, type=Path, help="output directory")
    parser.add_argument("--suite", default="tpcds", help="SQL benchmark suite to run")
    parser.add_argument(
        "--queries", default="1-99", type=query_list, help="for example 1-71,73-99"
    )
    parser.add_argument("--partitions", default=4, type=int)
    parser.add_argument(
        "--pools", default="fair,greedy", type=lambda v: v.split(","),
        help="memory pool types",
    )
    parser.add_argument(
        "--joins", default="hash,smj", type=lambda v: v.split(","),
        help="hash, or smj to plan sort-merge joins (prefer_hash_join = false)",
    )
    parser.add_argument(
        "--fractions", default="0.5,0.25,0.1",
        type=lambda v: [float(f) for f in v.split(",")],
        help="memory limits, as fractions of each query's peak reservation",
    )
    parser.add_argument(
        "--min-peak", default=MIB, type=int,
        help="only limit the queries that reserve at least this many bytes",
    )
    parser.add_argument(
        "--timeout", default=600, type=int, help="seconds allowed for one run"
    )
    parser.add_argument(
        "--summary-only", action="store_true",
        help="write the report of the results already in --output",
    )
    args = parser.parse_args()

    args.output.mkdir(parents=True, exist_ok=True)
    results_path = args.output / "results.jsonl"
    if not args.summary_only:
        run(args, results_path)
    rows = [json.loads(line) for line in results_path.read_text().splitlines()]
    summary = summarize(rows)
    (args.output / "summary.md").write_text(summary)
    print("\n" + summary)


if __name__ == "__main__":
    main()
