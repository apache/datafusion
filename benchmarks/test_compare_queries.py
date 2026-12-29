# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
# SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

import io
import json
import unittest
from contextlib import redirect_stdout
from pathlib import Path
from tempfile import TemporaryDirectory

from compare import compare


def report(base, branch, detailed=False):
    def write(path, cases):
        path.parent.mkdir()
        queries = [
            {
                "query": name,
                "start_time": 0,
                "success": bool(times),
                "iterations": [{"elapsed": t, "row_count": 1} for t in times],
            }
            for name, *times in cases
        ]
        context = dict(
            benchmark_version="1", datafusion_version="1",
            num_cpus=1, start_time=0, arguments=[],
        )
        path.write_text(json.dumps({"context": context, "queries": queries}))
        return path

    with TemporaryDirectory() as tmp, redirect_stdout(io.StringIO()) as output:
        compare(
            write(Path(tmp) / "base/run.json", base),
            write(Path(tmp) / "branch/run.json", branch),
            0.05,
            detailed,
        )
    return [
        [cell.strip() for cell in line.split("│")[1:-1]]
        for line in output.getvalue().splitlines()
        if line.startswith("│") and line.split("│")[1].strip() != "Query"
    ]


class CompareQueries(unittest.TestCase):
    def test_added_query_does_not_lower_average(self):
        rows = report([("a", 10)], [("a", 10), ("b", 80)])
        self.assertIn(["Qb", "-", "80.00 ms", "added"], rows)
        self.assertIn(["Average Time (branch)", "10.00ms"], rows)
        self.assertIn(["Total Time (branch)", "10.00ms"], rows)

    def test_match_by_name_in_baseline_order(self):
        rows = report(
            [("a", 10), ("b", 20), ("c", 30)],
            [("c", 15), ("d", 40), ("a", 20)],
        )
        self.assertEqual(rows[:4], [
            ["Qa", "10.00 ms", "20.00 ms", "2.00x slower"],
            ["Qb", "20.00 ms", "-", "removed"],
            ["Qc", "30.00 ms", "15.00 ms", "+2.00x faster"],
            ["Qd", "-", "40.00 ms", "added"],
        ])
        self.assertIn(["Average Time (base)", "20.00ms"], rows)
        self.assertIn(["Average Time (branch)", "17.50ms"], rows)

    def test_detailed_excludes_failures_and_unpaired_queries(self):
        rows = report([("a", 1, 3), ("b", 20)], [("a", 2, 4), ("b",), ("c",)], True)
        self.assertEqual(rows[1][2:], ["FAIL", "incomparable"])
        self.assertEqual(rows[2], ["Qc", "-", "FAIL", "added"])
        self.assertIn(["Queries with Failure", "2"], rows)
        self.assertIn(["Average Time (base)", "2.00ms"], rows)
        self.assertIn(["Average Time (branch)", "3.00ms"], rows)

    def test_no_overlap(self):
        rows = report([(1, 10)], [(2, 30)])
        self.assertIn(["Queries Added", "1"], rows)
        self.assertIn(["Queries Removed", "1"], rows)
        self.assertIn(["Average Time (base)", "N/A"], rows)
        self.assertIn(["Average Time (branch)", "N/A"], rows)

    def test_repeated_names_keep_each_occurrence(self):
        rows = report([("a", 1), ("a", 2)], [("a", 1), ("a", 2)])
        self.assertIn(["Queries with No Change", "2"], rows)

    def test_empty_baseline(self):
        rows = report([], [("grouped/Q11", 2, 4)], detailed=True)
        self.assertIn(["Qgrouped/Q11", "-", "2.00 / 3.00 ±1.00 / 4.00 ms", "added"], rows)
        self.assertIn(["Average Time (branch)", "N/A"], rows)
