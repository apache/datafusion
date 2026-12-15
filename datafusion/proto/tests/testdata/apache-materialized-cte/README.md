<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements
-->

# Apache DataFusion materialized CTE fixtures

Apache DataFusion commit `1b458bb8325408a72d2ef6f757a35dd0b8954d3e` wrote both
the binary Protobuf and Protobuf JSON files using its default plan codecs. The
queries use the PostgreSQL dialect and inline data.

- `two-readers` returns 9. Its optimized and physical plans include a scan with
  projection `[0]` and a scan with projection absent.
- `empty-projection` returns 3. Its optimized and physical plans include a scan
  with a present, empty projection. The volatile predicate retains the scan
  through optimization and always succeeds for the range of `random()`.

Both binary and JSON fixtures include raw and optimized logical plans and a
physical plan.
