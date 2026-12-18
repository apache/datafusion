#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
# SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

"""Regression tests for `benchmarks/bench.sh` `run`/`data` dispatcher parity."""

from pathlib import Path
import unittest

from check_bench_sh_dispatch import RUN_ONLY_SUITES, check_bench_sh_dispatch

ROOT = Path(__file__).resolve().parents[2]


class BenchShDispatchTest(unittest.TestCase):
    def setUp(self) -> None:
        self.bench_sh = (ROOT / "benchmarks/bench.sh").read_text(encoding="utf-8")

    def test_current_bench_sh(self) -> None:
        self.assertEqual(check_bench_sh_dispatch(self.bench_sh), [])

    def test_missing_data_branch_fails(self) -> None:
        broken = self.bench_sh.replace(
            "                array_agg_distinct)\n"
            "                    # Data is generated inline by the suite's SQL from range().\n"
            '                    echo "array_agg_distinct: no external data to generate"\n'
            "                    ;;\n",
            "",
            1,
        )
        self.assertNotEqual(broken, self.bench_sh)
        errors = check_bench_sh_dispatch(broken)
        self.assertEqual(len(errors), 1)
        self.assertIn(
            "suite `array_agg_distinct` is accepted by `bench.sh run`", errors[0]
        )

    def test_new_run_branch_without_data_fails(self) -> None:
        broken = self.bench_sh.replace(
            "                array_agg_distinct)\n"
            "                    run_array_agg_distinct\n"
            "                    ;;\n",
            "                array_agg_distinct)\n"
            "                    run_array_agg_distinct\n"
            "                    ;;\n"
            "                new_unpaired_suite)\n"
            "                    run_new_unpaired_suite\n"
            "                    ;;\n",
            1,
        )
        self.assertNotEqual(broken, self.bench_sh)
        errors = check_bench_sh_dispatch(broken)
        self.assertEqual(len(errors), 1)
        self.assertIn(
            "suite `new_unpaired_suite` is accepted by `bench.sh run`", errors[0]
        )

    def test_stale_run_only_allowlist_entry_fails(self) -> None:
        errors = check_bench_sh_dispatch(
            self.bench_sh, RUN_ONLY_SUITES | frozenset({"nonexistent_suite"})
        )
        self.assertEqual(len(errors), 1)
        self.assertIn(
            "suite `nonexistent_suite` is listed in RUN_ONLY_SUITES but is not in `bench.sh run`",
            errors[0],
        )

    def test_allowlisted_suite_with_data_branch_fails(self) -> None:
        errors = check_bench_sh_dispatch(
            self.bench_sh, RUN_ONLY_SUITES | frozenset({"array_agg_distinct"})
        )
        self.assertEqual(len(errors), 1)
        self.assertIn(
            "suite `array_agg_distinct` is listed in RUN_ONLY_SUITES but also has a `bench.sh data` branch",
            errors[0],
        )

    def test_duplicate_label_and_missing_catch_all_fail(self) -> None:
        script = """#!/usr/bin/env bash
    case "$COMMAND" in
        data)
            case "$BENCHMARK" in
                alpha)
                    echo 1
                    ;;
                alpha)
                    echo 2
                    ;;
                *)
                    exit 1
                    ;;
            esac
            ;;
        run)
            case "$BENCHMARK" in
                alpha)
                    run_alpha
                    ;;
            esac
            ;;
    esac
"""
        errors = check_bench_sh_dispatch(script, frozenset())
        self.assertTrue(
            any("duplicate case label `alpha` in `data)`" in err for err in errors),
            errors,
        )
        self.assertTrue(
            any("`run)` dispatcher is missing its `*)` catch-all" in err for err in errors),
            errors,
        )

    def test_pipe_labels_extglob_and_nested_case(self) -> None:
        script = """#!/usr/bin/env bash
    case "$COMMAND" in
        data)
            case "$BENCHMARK" in
                alpha|beta)
                    case "$MODE" in
                        fast) echo fast ;;
                    esac
                    ;;
                tpch*([0-9])) # extglob with inline comment
                    echo tpch
                    ;; # inline comment after terminator
                single_line) echo ok ;;
                *)
                    exit 1
                    ;;
            esac
            ;;
        run)
            case "$BENCHMARK" in
                alpha)
                    run_alpha
                    ;;
                beta)
                    run_beta
                    ;;
                tpch*([0-9]))
                    run_tpch
                    ;;
                single_line) run_single_line ;;
                criterion_only)
                    run_criterion_only
                    ;;
                *)
                    exit 1
                    ;;
            esac
            ;;
        compare)
            case "$BENCHMARK" in
                ignored_other_cmd) echo ok ;;
            esac
            ;;
    esac
"""
        self.assertEqual(
            check_bench_sh_dispatch(script, frozenset({"criterion_only"})),
            [],
        )


if __name__ == "__main__":
    unittest.main()
