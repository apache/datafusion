# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
# SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

"""Checks the verdicts of `compare.py`. Run with `uv run python -m unittest test_compare`."""

import contextlib
import io
import json
import os
import random
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

import compare

QUERIES = 10
ITERATIONS = 5

# Rich adds ANSI escapes to captured output if one of these variables is set.
PLAIN_ENV = {
    k: v for k, v in os.environ.items() if k not in ("FORCE_COLOR", "TTY_COMPATIBLE")
}


def noisy_run(rng: random.Random, scale: float, iterations: int = ITERATIONS) -> dict:
    """Return a run where each iteration has about 30% noise around `scale * 100` ms."""
    return {
        "context": {
            "benchmark_version": "0",
            "datafusion_version": "0",
            "num_cpus": 1,
            "start_time": 0,
            "arguments": [],
        },
        "queries": [
            {
                "query": q,
                "start_time": 0,
                "iterations": [
                    {"elapsed": scale * 100 * rng.uniform(0.7, 1.3), "row_count": 1}
                    for _ in range(iterations)
                ],
            }
            for q in range(1, QUERIES + 1)
        ],
    }


def fixed_run(elapsed: list, success: bool = True) -> dict:
    """Return a run of one query with these exact timings."""
    run = noisy_run(random.Random(0), 1.0)
    run["queries"] = [
        {
            "query": 1,
            "start_time": 0,
            "iterations": [{"elapsed": e, "row_count": 1} for e in elapsed],
            "success": success,
        }
    ]
    return run


@contextlib.contextmanager
def result_files(baseline: dict, comparison: dict):
    """Write both runs to disk. Yield the paths, in directories `base` and `comp`."""
    with tempfile.TemporaryDirectory() as tmp:
        paths = []
        for name, data in [("base", baseline), ("comp", comparison)]:
            path = Path(tmp) / name / "result.json"
            path.parent.mkdir()
            path.write_text(json.dumps(data))
            paths.append(path)
        yield paths


def run_compare(baseline: dict, comparison: dict, **kwargs) -> str:
    out = io.StringIO()
    with (
        result_files(baseline, comparison) as paths,
        contextlib.redirect_stdout(out),
        mock.patch.dict(os.environ, PLAIN_ENV, clear=True),
    ):
        compare.compare(*paths, 0.05, **{"detailed": False, **kwargs})
    return out.getvalue()


def run_cli(baseline: dict, comparison: dict, *args: str) -> str:
    with result_files(baseline, comparison) as paths:
        return subprocess.run(
            [sys.executable, compare.__file__, *map(str, paths), *args],
            check=True,
            capture_output=True,
            encoding="utf-8",
            env={**PLAIN_ENV, "PYTHONIOENCODING": "utf-8"},
        ).stdout


class CompareTest(unittest.TestCase):
    def test_noisy_a_a_reports_no_change(self):
        rng = random.Random(1)
        out = run_compare(noisy_run(rng, 1.0), noisy_run(rng, 1.0))
        self.assertEqual(out.count("no change"), QUERIES, out)
        self.assertNotIn("faster", out.split("Queries Faster")[0])
        self.assertNotIn("slower", out.split("Queries Faster")[0])

    def test_two_x_slowdown_is_reported(self):
        rng = random.Random(2)
        out = run_compare(noisy_run(rng, 1.0), noisy_run(rng, 2.0))
        self.assertEqual(out.count("x slower"), QUERIES, out)
        self.assertNotIn("no change", out.split("Queries Faster")[0])

    def test_two_x_speedup_is_reported(self):
        rng = random.Random(3)
        out = run_compare(noisy_run(rng, 2.0), noisy_run(rng, 1.0))
        self.assertEqual(out.count("x faster"), QUERIES, out)

    def test_single_iteration_uses_threshold(self):
        base = noisy_run(random.Random(4), 1.0, iterations=1)
        comp = json.loads(json.dumps(base))
        comp["queries"][0]["iterations"][0]["elapsed"] *= 1.5
        out = run_compare(base, comp, show_ci=True)
        self.assertIn("1.50x slower", out)
        self.assertEqual(out.count("no change"), QUERIES - 1, out)
        self.assertIn("n/a", out)

    def test_zero_time_uses_threshold(self):
        some, zero = [100.0, 100.0, 100.0], [0.0, 100.0, 101.0]
        for base, comp, detailed, verdict in [
            (some, zero, True, "+1.49x faster"),
            (some, zero, False, "+infx faster"),
            (zero, some, True, "1.49x slower"),
            (zero, some, False, "infx slower"),
            (zero, zero, False, "no change"),
            ([0.0], [0.0], False, "no change"),
        ]:
            with self.subTest(base=base, comp=comp, detailed=detailed):
                out = run_compare(fixed_run(base), fixed_run(comp), detailed=detailed)
                self.assertIn(verdict, out)
                self.assertIn("n/a", out)

    def test_threshold_is_inclusive(self):
        for iterations in (1, 5):
            for elapsed, verdict in [
                (94.9, "+1.05x faster"),
                (95.0, "no change"),
                (105.0, "no change"),
                (105.1, "1.05x slower"),
            ]:
                with self.subTest(iterations=iterations, elapsed=elapsed):
                    out = run_compare(
                        fixed_run([100.0] * iterations), fixed_run([elapsed] * iterations)
                    )
                    self.assertIn(verdict, out)

    def test_ci_precision_shows_the_side_of_one(self):
        for ci, text in [
            ((1.004, 1.1), "[1.004, 1.100]"),
            ((0.9, 0.99996), "[0.90000, 0.99996]"),
            ((0.98, 1.0004), "[0.9800, 1.0004]"),
            ((1.0, 1.1), "[1.00, 1.10]"),
            ((1.03, 1.14), "[1.03, 1.14]"),
        ]:
            with self.subTest(ci=ci):
                self.assertEqual(compare.format_ci(*ci), text)

    def test_ci_endpoint_near_one_in_the_table(self):
        out = run_compare(
            fixed_run([100.0] * 5), fixed_run([97.5, 110.0, 110.0, 110.0, 110.0])
        )
        self.assertIn("1.07x slower", out)
        self.assertIn("[1.004, 1.148]", out)

    def test_failed_side_is_named(self):
        for base_ok, comp_ok, verdict in [
            (False, True, "incomparable (baseline failed)"),
            (True, False, "incomparable (comparison failed)"),
            (False, False, "incomparable (both failed)"),
        ]:
            for show_times in (True, False):
                with self.subTest(verdict=verdict, show_times=show_times):
                    # A failed query can have no iterations.
                    out = run_compare(
                        fixed_run([100.0] * 3 if base_ok else [], success=base_ok),
                        fixed_run([100.0] * 3 if comp_ok else [], success=comp_ok),
                        show_times=show_times,
                    )
                    self.assertIn(verdict, out)
                    self.assertRegex(out, r"Queries with Failure +│ +1 │")

    def test_hide_times_drops_time_columns(self):
        rng = random.Random(5)
        base, comp = noisy_run(rng, 1.0), noisy_run(rng, 2.0)
        shown = run_compare(base, comp).split("Benchmark Summary")[0]
        hidden = run_compare(base, comp, show_times=False).split("Benchmark Summary")[0]
        self.assertIn(" ms ", shown)
        self.assertNotIn(" ms ", hidden)
        self.assertEqual(hidden.count("x slower"), QUERIES, hidden)

    def test_cli_hides_both_column_groups(self):
        rng = random.Random(7)
        base, comp = noisy_run(rng, 1.0), noisy_run(rng, 2.0)
        queries, summary = run_cli(base, comp).split("┃ Benchmark Summary")
        compact_queries, compact_summary = run_cli(
            base, comp, "--no-show-times", "--no-show-ci"
        ).split("┃ Benchmark Summary")

        def header(table: str) -> list:
            line = next(line for line in table.splitlines() if "Query" in line)
            return [cell.strip() for cell in line.strip("┃").split("┃")]

        self.assertEqual(
            header(queries), ["Query", "base", "comp", "Change", "95% CI (mean ratio)"]
        )
        self.assertEqual(header(compact_queries), ["Query", "Change"])
        self.assertEqual(compact_queries.count("x slower"), QUERIES, compact_queries)
        self.assertEqual(compact_summary, summary)

    def test_ci_matches_welch_t_test(self):
        # Reference: `scipy.stats.ttest_ind(log(c), log(b), equal_var=False)`, with
        # the critical value for 4 degrees of freedom instead of 4.97.
        ratio, low, high = compare.mean_ratio_ci([100.0, 104.0, 98.0], [120.0, 131.0, 118.0, 125.0])
        self.assertAlmostEqual(ratio, 1.2262, places=4)
        self.assertAlmostEqual(low, 1.1310, places=4)
        self.assertAlmostEqual(high, 1.3294, places=4)

    def test_a_a_false_positive_rate(self):
        # Right-skewed noise, like real timings: a fixed cost plus a random delay.
        # The bootstrap of the medians gave about 33%, 10% and 3% here.
        rng = random.Random(6)
        trials = 2000
        for iterations in (2, 3, 5, 10):
            false_positives = 0
            for _ in range(trials):
                b, c = (
                    [100 + rng.expovariate(1 / 10) for _ in range(iterations)] for _ in range(2)
                )
                _, low, high = compare.mean_ratio_ci(b, c)
                false_positives += low > 1.0 or high < 1.0
            with self.subTest(iterations=iterations):
                self.assertLess(false_positives / trials, 0.06)

    def test_separated_samples_are_reported_at_small_n(self):
        for base, comp in [
            ([100.0, 101.0], [150.0, 151.5]),
            ([100.0, 101.0, 102.0], [110.0, 111.0, 112.0]),
        ]:
            with self.subTest(iterations=len(base)):
                self.assertIn("x slower", run_compare(fixed_run(base), fixed_run(comp)))
                self.assertIn("x faster", run_compare(fixed_run(comp), fixed_run(base)))

    def test_small_noisy_samples_are_not_reported(self):
        # The samples do not overlap, but two noisy values per side prove nothing.
        out = run_compare(fixed_run([100.0, 120.0]), fixed_run([125.0, 150.0]))
        self.assertIn("no change", out)


if __name__ == "__main__":
    unittest.main()
