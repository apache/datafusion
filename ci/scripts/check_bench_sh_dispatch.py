#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
# SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

"""
Validate that every benchmark suite accepted by `benchmarks/bench.sh run`
is also accepted by `benchmarks/bench.sh data`, unless explicitly exempted
in RUN_ONLY_SUITES (for Criterion `[[bench]]` targets that do not use `data`).
"""

from pathlib import Path
import sys

BENCH_SH_REL_PATH = "benchmarks/bench.sh"

# Suites dispatched by `bench.sh run` through `cargo bench` (Criterion
# `[[bench]]` targets) that never participate in `bench.sh data`.
RUN_ONLY_SUITES = frozenset(
    {
        "cancellation",
    }
)


def _split_case_label_line(stripped: str) -> tuple[str, str] | None:
    """Split a `case` label line into `(pattern_text, remainder_after_paren)`."""
    start = 1 if stripped.startswith("(") else 0
    depth = 0
    for idx in range(start, len(stripped)):
        ch = stripped[idx]
        if ch == "(":
            depth += 1
        elif ch == ")":
            if depth > 0:
                depth -= 1
            else:
                return stripped[start:idx].strip(), stripped[idx + 1 :].strip()
    return None


def _extract_benchmark_case(
    lines: list[str], start_idx: int, cmd_name: str
) -> tuple[set[str], list[str], int]:
    """Parse one `case "$BENCHMARK" in ... esac` block starting at `start_idx`."""
    labels: set[str] = set()
    errors: list[str] = []
    has_catch_all = False
    expect_label = True
    nested_case = 0

    i = start_idx + 1
    while i < len(lines):
        stripped = lines[i].strip()
        if not stripped or stripped.startswith("#"):
            i += 1
            continue

        if nested_case > 0:
            if stripped.startswith("case ") and stripped.endswith(" in"):
                nested_case += 1
            elif stripped == "esac":
                nested_case -= 1
            i += 1
            continue

        if stripped == "esac":
            if not has_catch_all:
                errors.append(
                    f"  - `{cmd_name})` dispatcher is missing its `*)` catch-all branch"
                )
            if not labels:
                errors.append(
                    f"  - `{cmd_name})` dispatcher contained no suite labels"
                )
            return labels, errors, i

        if expect_label:
            parsed = _split_case_label_line(stripped)
            if parsed is None:
                errors.append(
                    f"  - expected case label ending with `)` in `{cmd_name})` "
                    f"at line {i + 1}: {stripped!r}"
                )
                return set(), errors, i
            raw, remainder = parsed
            for part in raw.split("|"):
                pat = part.strip()
                if pat == "*":
                    has_catch_all = True
                elif pat in labels:
                    errors.append(
                        f"  - duplicate case label `{pat}` in `{cmd_name})` dispatcher"
                    )
                elif pat:
                    labels.add(pat)
            if not remainder.endswith(";;"):
                expect_label = False
        else:
            if stripped.startswith("case ") and stripped.endswith(" in"):
                nested_case += 1
            elif stripped.startswith(";;") or stripped.endswith(";;"):
                expect_label = True
        i += 1

    errors.append(
        f"  - unclosed `case \"$BENCHMARK\" in` block inside `{cmd_name})`"
    )
    return set(), errors, i


def check_bench_sh_dispatch(
    script_text: str, run_only_suites: frozenset[str] = RUN_ONLY_SUITES
) -> list[str]:
    """Return parity or structural errors in `benchmarks/bench.sh` dispatchers."""
    lines = script_text.replace("\r\n", "\n").replace("\r", "\n").split("\n")

    cmd_start = None
    for idx, line in enumerate(lines):
        if line.strip() == 'case "$COMMAND" in':
            if cmd_start is not None:
                return [
                    f"  - expected 1 `case \"$COMMAND\" in` dispatcher in {BENCH_SH_REL_PATH}"
                ]
            cmd_start = idx
    if cmd_start is None:
        return [f"  - could not find `case \"$COMMAND\" in` in {BENCH_SH_REL_PATH}"]

    cmd_indent = lines[cmd_start][: len(lines[cmd_start]) - len(lines[cmd_start].lstrip())]
    dispatchers: dict[str, tuple[set[str], list[str]]] = {}
    current_cmd: str | None = None
    cmd_arm_indent: str | None = None

    i = cmd_start + 1
    while i < len(lines):
        line = lines[i]
        stripped = line.strip()
        if line == f"{cmd_indent}esac":
            break
        line_indent = line[: len(line) - len(line.lstrip())]
        if stripped in ("data)", "run)"):
            current_cmd = stripped[:-1]
            cmd_arm_indent = line_indent
        elif (
            cmd_arm_indent is not None
            and line_indent == cmd_arm_indent
            and stripped.endswith(")")
        ):
            current_cmd = None
        elif current_cmd in ("data", "run") and stripped == 'case "$BENCHMARK" in':
            if current_cmd in dispatchers:
                return [
                    f"  - duplicate `case \"$BENCHMARK\" in` inside `{current_cmd})`"
                ]
            labels, errs, i = _extract_benchmark_case(lines, i, current_cmd)
            dispatchers[current_cmd] = (labels, errs)
        i += 1

    missing_cmds = [cmd for cmd in ("data", "run") if cmd not in dispatchers]
    if missing_cmds:
        return [
            f"  - missing `case \"$BENCHMARK\" in` dispatcher for {missing_cmds} "
            f"in {BENCH_SH_REL_PATH}"
        ]

    data_labels, data_errors = dispatchers["data"]
    run_labels, run_errors = dispatchers["run"]
    errors = data_errors + run_errors
    if errors:
        return errors

    for suite in sorted(run_labels - data_labels - run_only_suites):
        errors.append(
            f"  - suite `{suite}` is accepted by `bench.sh run` but missing from "
            f"`bench.sh data` (add a `data)` branch, or list Criterion-only "
            f"targets in RUN_ONLY_SUITES)"
        )

    for suite in sorted(run_only_suites - run_labels):
        errors.append(
            f"  - suite `{suite}` is listed in RUN_ONLY_SUITES but is not in "
            f"`bench.sh run`"
        )

    for suite in sorted(run_only_suites & data_labels):
        errors.append(
            f"  - suite `{suite}` is listed in RUN_ONLY_SUITES but also has a "
            f"`bench.sh data` branch"
        )

    return errors


def main() -> None:
    repo_root = Path(__file__).resolve().parents[2]
    bench_sh = repo_root / BENCH_SH_REL_PATH
    errors = check_bench_sh_dispatch(bench_sh.read_text(encoding="utf-8"))
    if errors:
        print(f"ERROR: Problems found with dispatchers in {BENCH_SH_REL_PATH}:\n")
        print("\n".join(errors))
        print()
        sys.exit(1)

    print(
        f"OK: Every `bench.sh run` suite in {BENCH_SH_REL_PATH} has a matching "
        f"`bench.sh data` branch (or is in RUN_ONLY_SUITES)."
    )


if __name__ == "__main__":
    main()
