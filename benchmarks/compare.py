#!/usr/bin/env python
# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
# SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

from __future__ import annotations

import argparse
import json
import math
import statistics
from dataclasses import dataclass
from typing import Dict, List, Any
from pathlib import Path
from argparse import ArgumentParser

try:
    from rich.console import Console
    from rich.table import Table
except ImportError:
    print("Couldn't import modules -- run with uv (`uv run compare.py`)")
    raise


@dataclass
class QueryResult:
    elapsed: float
    row_count: int

    @classmethod
    def load_from(cls, data: Dict[str, Any], metric: str) -> QueryResult:
        return cls(elapsed=data[metric], row_count=data["row_count"])


@dataclass
class QueryRun:
    query: int
    iterations: List[QueryResult]
    start_time: int
    success: bool = True

    @classmethod
    def load_from(cls, data: Dict[str, Any], metric: str) -> QueryRun:
        return cls(
            query=data["query"],
            iterations=[QueryResult.load_from(iteration, metric) for iteration in data["iterations"]],
            start_time=data["start_time"],
            success=data.get("success", True),
        )

    @property
    def min_execution_time(self) -> float:
        assert len(self.iterations) >= 1

        return min(iteration.elapsed for iteration in self.iterations)


    @property
    def max_execution_time(self) -> float:
        assert len(self.iterations) >= 1

        return max(iteration.elapsed for iteration in self.iterations)


    @property
    def mean_execution_time(self) -> float:
        assert len(self.iterations) >= 1

        total = sum(iteration.elapsed for iteration in self.iterations)
        return total / len(self.iterations)


    @property
    def stddev_execution_time(self) -> float:
        assert len(self.iterations) >= 1

        mean = self.mean_execution_time
        squared_diffs = [(iteration.elapsed - mean) ** 2 for iteration in self.iterations]
        variance = sum(squared_diffs) / len(self.iterations)
        return math.sqrt(variance)

    def execution_time_report(self, detailed = False) -> tuple[float, str]:
        if detailed:
            mean_execution_time = self.mean_execution_time
            return (
                mean_execution_time,
                f"{self.min_execution_time:.2f} / {mean_execution_time :.2f} ±{self.stddev_execution_time:.2f} / {self.max_execution_time:.2f} ms"
            )
        else:
            # Use minimum execution time to account for variations / other
            # things the system was doing
            min_execution_time = self.min_execution_time
            return (
                min_execution_time,
                f"{min_execution_time :.2f} ms"
            )


# Two-sided 95% critical values of Student's t for 1 to 30 degrees of freedom.
T_CRITICAL_95 = [
    12.706, 4.303, 3.182, 2.776, 2.571, 2.447, 2.365, 2.306, 2.262, 2.228,
    2.201, 2.179, 2.160, 2.145, 2.131, 2.120, 2.110, 2.101, 2.093, 2.086,
    2.080, 2.074, 2.069, 2.064, 2.060, 2.056, 2.052, 2.048, 2.045, 2.042,
]


def mean_ratio_ci(
    baseline: List[float], comparison: List[float]
) -> tuple[float, float, float]:
    """Return `(ratio, low, high)` for the ratio of the geometric means.

    `low` and `high` bound a 95% confidence interval from Welch's t-test on the
    log times. Each side needs at least two values. The sides can have different
    variances and different numbers of iterations.

    The 95% coverage is approximate. It assumes roughly log-normal times. If the
    times cluster around two values, such as 100 and 140 ms, about 12% of the
    intervals at two iterations exclude 1.0 without any real change. At three
    iterations, about 3% do.

    A percentile bootstrap of the medians is not reliable here. With two or three
    iterations it excludes 1.0 whenever the two samples do not overlap. Without
    any real change, that occurs in 1/3 and 1/10 of the comparisons.

    The interval covers only the variation between iterations of one process. It
    cannot detect a machine that drifts between a baseline run and a later
    comparison run. Use `interleave.py` for that.
    """
    log_b = [math.log(x) for x in baseline]
    log_c = [math.log(x) for x in comparison]
    diff = statistics.fmean(log_c) - statistics.fmean(log_b)
    var_b = statistics.variance(log_b) / len(log_b)
    var_c = statistics.variance(log_c) / len(log_c)
    var = var_b + var_c
    margin = 0.0
    if var > 0:
        # Welch-Satterthwaite. Rounding down, and the cap at the end of the table,
        # both make the interval wider.
        df = var**2 / (var_b**2 / (len(log_b) - 1) + var_c**2 / (len(log_c) - 1))
        df = min(max(int(df), 1), len(T_CRITICAL_95))
        margin = T_CRITICAL_95[df - 1] * math.sqrt(var)
    # `exp` and `log` turn 105 / 100 into 1.0500000000000003, which is outside an
    # inclusive 5% band.
    ratio, low, high = (
        round(math.exp(x), 12) for x in (diff, diff - margin, diff + margin)
    )
    return ratio, low, high


def format_ci(low: float, high: float) -> str:
    """Use two decimals, or more if an endpoint that is not 1.0 would read as 1.0."""
    decimals = 2
    while any(x != 1.0 and round(x, decimals) == 1.0 for x in (low, high)):
        decimals += 1
    return f"[{low:.{decimals}f}, {high:.{decimals}f}]"


def within_noise(ratio: float, noise_threshold: float) -> bool:
    """Both ends of the band count as noise: a ratio of exactly 0.95 or 1.05 is no change."""
    return 1.0 - noise_threshold <= ratio <= 1.0 + noise_threshold


def classify_change(
    baseline: QueryRun,
    comparison: QueryRun,
    baseline_value: float,
    comparison_value: float,
    noise_threshold: float,
) -> tuple[float, tuple[float, float] | None, bool]:
    """Return `(ratio, ci, significant)` for one query.

    With at least two iterations on each side, `ratio` is the ratio of the
    geometric means. The change is significant only when the 95% CI excludes
    1.0 and `ratio` lies outside `noise_threshold`. With fewer iterations, or
    with a time that is not positive and so has no logarithm, no CI exists. The
    verdict then uses `comparison_value / baseline_value` and the threshold alone.
    """
    b = [i.elapsed for i in baseline.iterations]
    c = [i.elapsed for i in comparison.iterations]
    if len(b) < 2 or len(c) < 2 or min(b + c) <= 0:
        if baseline_value == comparison_value:
            ratio = 1.0
        elif baseline_value == 0:
            ratio = math.inf
        else:
            ratio = comparison_value / baseline_value
        return ratio, None, not within_noise(ratio, noise_threshold)
    ratio, low, high = mean_ratio_ci(b, c)
    excludes_one = low > 1.0 or high < 1.0
    return ratio, (low, high), excludes_one and not within_noise(ratio, noise_threshold)


@dataclass
class Context:
    benchmark_version: str
    datafusion_version: str
    num_cpus: int
    start_time: int
    arguments: List[str]

    @classmethod
    def load_from(cls, data: Dict[str, Any]) -> Context:
        return cls(
            benchmark_version=data["benchmark_version"],
            datafusion_version=data["datafusion_version"],
            num_cpus=data["num_cpus"],
            start_time=data["start_time"],
            arguments=data["arguments"],
        )


@dataclass
class BenchmarkRun:
    context: Context
    queries: List[QueryRun]

    @classmethod
    def load_from(cls, data: Dict[str, Any], metric: str) -> BenchmarkRun:
        return cls(
            context=Context.load_from(data["context"]),
            queries=[QueryRun.load_from(result, metric) for result in data["queries"]],
        )

    @classmethod
    def load_from_file(cls, path: Path, metric: str) -> BenchmarkRun:
        with open(path, "r") as f:
            return cls.load_from(json.load(f), metric)


def compare(
    baseline_path: Path,
    comparison_path: Path,
    noise_threshold: float,
    detailed: bool,
    show_ci: bool = True,
    show_times: bool = True,
    metric: str = "elapsed",
) -> None:
    baseline = BenchmarkRun.load_from_file(baseline_path, metric)
    comparison = BenchmarkRun.load_from_file(comparison_path, metric)

    console = Console(width=200)

    # use basename as the column names
    baseline_header = baseline_path.parent.name
    comparison_header = comparison_path.parent.name

    table = Table(show_header=True, header_style="bold magenta")
    table.add_column("Query", style="dim", no_wrap=True)
    if show_times:
        table.add_column(baseline_header, justify="right", style="dim", no_wrap=True)
        table.add_column(comparison_header, justify="right", style="dim", no_wrap=True)
    table.add_column("Change", justify="right", style="dim", no_wrap=True)
    if show_ci:
        table.add_column("95% CI (mean ratio)", justify="right", style="dim", no_wrap=True)

    faster_count = 0
    slower_count = 0
    no_change_count = 0
    failure_count = 0
    total_baseline_time = 0
    total_comparison_time = 0

    for baseline_result, comparison_result in zip(baseline.queries, comparison.queries):
        assert baseline_result.query == comparison_result.query

        base_failed = not baseline_result.success
        comp_failed = not comparison_result.success
        # If a query fails, its execution time is excluded from the performance comparison
        if base_failed or comp_failed:
            if base_failed and comp_failed:
                failed_side = "both"
            else:
                failed_side = "baseline" if base_failed else "comparison"
            change_text = f"incomparable ({failed_side} failed)"
            failure_count += 1
            times = [
                "FAIL" if base_failed else baseline_result.execution_time_report(detailed)[1],
                "FAIL" if comp_failed else comparison_result.execution_time_report(detailed)[1],
            ]
            table.add_row(
                f"Q{baseline_result.query}",
                *(times if show_times else []),
                change_text,
                *([""] if show_ci else []),
            )
            continue

        baseline_value, baseline_text = baseline_result.execution_time_report(detailed)
        comparison_value, comparison_text = comparison_result.execution_time_report(detailed)

        total_baseline_time += baseline_value
        total_comparison_time += comparison_value

        change, ci, significant = classify_change(
            baseline_result,
            comparison_result,
            baseline_value,
            comparison_value,
            noise_threshold,
        )

        if not significant:
            change_text = "no change"
            no_change_count += 1
        elif change < 1.0:
            speedup = 1 / change if change else math.inf
            change_text = f"+{speedup:.2f}x faster"
            faster_count += 1
        else:
            change_text = f"{change:.2f}x slower"
            slower_count += 1

        table.add_row(
            f"Q{baseline_result.query}",
            *([baseline_text, comparison_text] if show_times else []),
            change_text,
            *([format_ci(*ci) if ci else "n/a"] if show_ci else []),
        )

    console.print(table)

    # Calculate averages
    avg_baseline_time = 0.0
    avg_comparison_time = 0.0
    if len(baseline.queries) - failure_count > 0:
        avg_baseline_time = total_baseline_time / (len(baseline.queries) - failure_count)
    if len(comparison.queries) - failure_count > 0:
        avg_comparison_time = total_comparison_time / (len(comparison.queries) - failure_count)

    # Summary table
    summary_table = Table(show_header=True, header_style="bold magenta")
    summary_table.add_column("Benchmark Summary", justify="left", style="dim")
    summary_table.add_column("", justify="right", style="dim")

    summary_table.add_row(f"Total Time ({baseline_header})", f"{total_baseline_time:.2f}ms")
    summary_table.add_row(f"Total Time ({comparison_header})", f"{total_comparison_time:.2f}ms")
    summary_table.add_row(f"Average Time ({baseline_header})", f"{avg_baseline_time:.2f}ms")
    summary_table.add_row(f"Average Time ({comparison_header})", f"{avg_comparison_time:.2f}ms")
    summary_table.add_row("Queries Faster", str(faster_count))
    summary_table.add_row("Queries Slower", str(slower_count))
    summary_table.add_row("Queries with No Change", str(no_change_count))
    summary_table.add_row("Queries with Failure", str(failure_count))

    console.print(summary_table)

def main() -> None:
    parser = ArgumentParser()
    compare_parser = parser
    compare_parser.add_argument(
        "baseline_path",
        type=Path,
        help="Path to the baseline summary file.",
    )
    compare_parser.add_argument(
        "comparison_path",
        type=Path,
        help="Path to the comparison summary file.",
    )
    compare_parser.add_argument(
        "--noise-threshold",
        type=float,
        default=0.05,
        help="Minimum relative change to report (default: 0.05, which is +/- 5%%). "
        "If both sides have at least two iterations of a query, a change must also "
        "have a 95%% confidence interval that excludes 1.0. If either side has one "
        "iteration or a time of zero, no interval exists and this threshold alone decides.",
    )
    compare_parser.add_argument(
        "--detailed",
        action=argparse.BooleanOptionalAction,
        default=False,
        help="Show detailed result comparison instead of minimum runtime.",
    )

    compare_parser.add_argument(
        "--show-ci",
        action=argparse.BooleanOptionalAction,
        default=True,
        help="Show a column with the 95%% confidence interval of the ratio of geometric "
        "means, or n/a if either side has one iteration or a time of zero. Use "
        "--no-show-ci to hide it.",
    )

    compare_parser.add_argument(
        "--show-times",
        action=argparse.BooleanOptionalAction,
        default=True,
        help="Show the per-query time columns. Use --no-show-times to hide them.",
    )

    compare_parser.add_argument(
        "--metric",
        choices=["elapsed", "plan_elapsed", "execute_elapsed"],
        default="elapsed",
        help="Time to compare: the whole query, its planning, or its execution. "
        "Results files from older runners only have the whole query.",
    )

    options = parser.parse_args()

    compare(
        options.baseline_path,
        options.comparison_path,
        options.noise_threshold,
        options.detailed,
        options.show_ci,
        options.show_times,
        options.metric,
    )



if __name__ == "__main__":
    main()
