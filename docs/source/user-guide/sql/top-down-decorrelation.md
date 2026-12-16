<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements
-->

# Top-down decorrelation

DataFusion can rewrite supported correlated subqueries using the distinct
tuples of outer values that the inner query references. Each tuple is a
**binding**. The rewritten query matches inner results to every occurrence
of the original outer row, including duplicate rows. A `NULL` in the binding
can match the same binding during that join. SQL predicates inside the query
keep their own comparison and `NULL` semantics.

The experimental option `datafusion.optimizer.enable_top_down_decorrelation`
defaults to `false`. Use `SET` and `RESET` to change it for the current session.

## Independent subqueries in a SELECT list

DataFusion can rewrite a correlated subquery while another expression in
the same projection keeps its own scalar subquery. Here the ordered lookup
returns `11` for both occurrences of key `1`, `20` for key `2` and `NULL` for
the other two rows. The independent subquery returns `7` for every row.

```sql
SET datafusion.optimizer.enable_top_down_decorrelation = true;

SELECT o.x,
       (SELECT v FROM (VALUES (1, 10), (1, 11), (2, 20), (NULL, 30)) AS i(k, v)
        WHERE i.k = o.x ORDER BY v DESC LIMIT 1) AS answer,
       (SELECT 7) AS other
FROM (VALUES (1), (1), (2), (3), (NULL)) AS o(x);

RESET datafusion.optimizer.enable_top_down_decorrelation;
```

## Membership uses the comparison type

`IN` and `NOT IN` compare the typed values produced by the subquery. A cast
from an integer to `VARCHAR` produces text, so the probe `'01'` differs from
the result `'1'`. Below, row `1` matches, row `2` has no match, and row `3`
has an empty right side. Row `4` has no match and a `NULL` on the right, so
its result is `NULL`.

```sql
SET datafusion.optimizer.enable_top_down_decorrelation = true;

SELECT o.id, o.probe IN (
  SELECT CAST(i.k AS VARCHAR)
  FROM (VALUES (1), (2), (NULL)) AS i(k)
  WHERE i.k > o.lo OR (o.id = 4 AND i.k IS NULL)
) AS matches
FROM (VALUES (1, 0, '1'), (2, 0, '01'), (3, 2, NULL), (4, 0, '01')) AS o(id, lo, probe)
ORDER BY o.id;

RESET datafusion.optimizer.enable_top_down_decorrelation;
```

## Join keys inside a subquery

The inner `k` below is the merged key from `USING (k)`. The full join keeps
`1` from the left and `2` from the right. Only `o.k` comes from the outer
query. The result is `(1, true)`, `(2, true)`, and `(3, false)`.

```sql
SET datafusion.optimizer.enable_top_down_decorrelation = true;

SELECT o.k, EXISTS (
  SELECT 1 FROM (VALUES (1)) AS l(k)
  FULL JOIN (VALUES (2)) AS r(k) USING (k)
  WHERE k = o.k
) AS hit
FROM (VALUES (1), (2), (3)) AS o(k)
ORDER BY o.k;

RESET datafusion.optimizer.enable_top_down_decorrelation;
```

Use `l.k` or `r.k` to read one side, including its `NULL` on unmatched rows.
With `ON l.k = r.k` in place of `USING (k)`, the unqualified `k` is
ambiguous. The planner reports the ambiguity even when the outer query
has a single column named `k`.

## Outer references inside LATERAL

A lateral query can refer to an enclosing query even if it reads no
columns from the table immediately to its left. Here `o.k` belongs to
the outermost query. Its three rows have two non-null values, so
`COUNT(o.k)` returns `2`.

```sql
SET datafusion.optimizer.enable_top_down_decorrelation = true;

SELECT (
  SELECT l.n
  FROM (VALUES (1)) AS i(k)
  CROSS JOIN LATERAL (SELECT COUNT(o.k) AS n) AS l
  LIMIT 1
) AS n
FROM (VALUES (5), (NULL), (5)) AS o(k);

RESET datafusion.optimizer.enable_top_down_decorrelation;
```

With an empty outer input, the query still returns one row with a count of `0`.
Replacing `COUNT(o.k)` with `COUNT(o.k) + i.k` reads both scopes and
returns `3` for the rows above.

## Aggregates with nested subqueries

When an aggregate refers only to enclosing queries, the nearest one it
references supplies the rows. Its arguments, `FILTER` and `ORDER BY` can
reach those columns through a nested subquery. Here `m` supplies the rows
for `SUM` and `o.x` stays fixed while the sum runs.
For `o.x = 1`, the sum is `2 + 3 + 3 = 8`.
For `o.x = 4`, it is `5 + 6 + 6 = 17`.

```sql
SET datafusion.optimizer.enable_top_down_decorrelation = true;

SELECT o.x, (SELECT (SELECT SUM(m.x + (SELECT o.x)))
             FROM (VALUES (1), (2), (2), (NULL)) AS m(x)) AS n
FROM (VALUES (1), (4), (NULL)) AS o(x)
ORDER BY o.x;

RESET datafusion.optimizer.enable_top_down_decorrelation;
```

For `o.x IS NULL`, every term is `NULL`, so `SUM` returns `NULL`. The scalar
subquery containing the call still has its own row count. Adding
`FROM (VALUES (7), (8)) AS s(x)` to that subquery gives two rows and
raises a scalar cardinality error.

## Correlated set operations in `CASE`

Set operations compare values within each binding. `EXCEPT ALL` removes
one matching occurrence per row on the right. `INTERSECT ALL` keeps at
most as many occurrences as either side supplies. `COUNT(*)` observes the
remaining multiplicity. `EXISTS` observes whether any row remains.

The query below returns `(10, 1, -7)`, `(20, 1, 1)`, and `(30, 0, 0)`.
The first `WHEN` wins for row `10`. Rows `20` and `30` use the `EXISTS`
branch. The optimizer can compute a subquery's Boolean result before
`CASE` when the inner plan is proven repeatable and free of observable
evaluation errors. The enclosing `CASE` still selects its branches in
order.

```sql
SET datafusion.optimizer.enable_top_down_decorrelation = true;

SELECT o.id,
       (SELECT COUNT(*) FROM (
          SELECT l.v FROM (VALUES (1, 7), (1, 7), (2, 9)) AS l(k, v) WHERE l.k = o.k
          EXCEPT ALL
          SELECT r.v FROM (VALUES (1, 7), (2, 9)) AS r(k, v) WHERE r.k = o.k
        ) AS bag) AS n,
       CASE WHEN o.id = 10 THEN -7
            WHEN EXISTS (
              SELECT l.v FROM (VALUES (1, 7), (1, 7), (2, 9)) AS l(k, v) WHERE l.k = o.k
              EXCEPT ALL
              SELECT r.v FROM (VALUES (1, 7), (2, 9)) AS r(k, v) WHERE r.k = o.k
            ) THEN 1
            ELSE 0
       END AS present
FROM (VALUES (10, 1), (20, 1), (30, 2)) AS o(id, k)
ORDER BY o.id;

RESET datafusion.optimizer.enable_top_down_decorrelation;
```

## Equality keys in an ASOF join

In an [ASOF JOIN LATERAL](select.md#asof-join-lateral), the optimizer can use
an equality such as `i.k = l.k` as a join key without building a table of
distinct bindings. Each request still gets its own result. Both requests
for key `1` below match time `7`. The request with a `NULL` key has no
match, even though the readings include a `NULL` key.

```sql
SET datafusion.optimizer.enable_top_down_decorrelation = true;

SELECT l.id, r.ts
FROM (VALUES (1, 10, 1), (2, 10, 1), (3, 10, NULL)) AS l(id, ts, k)
ASOF JOIN LATERAL (
  SELECT i.ts
  FROM (VALUES (7, 1), (8, NULL), (9, 2)) AS i(ts, k)
  WHERE i.k = l.k
) AS r MATCH_CONDITION (l.ts >= r.ts)
ORDER BY l.id;

RESET datafusion.optimizer.enable_top_down_decorrelation;
```

The equality must compare a column of the immediate left input with a
right column of the same supported type. The right query can rename or
omit that column in its output. A `LIMIT` inside the right query can change
which readings compete, so the optimizer keeps the binding relation in
that case. It also keeps the binding relation if moving the equality would
add a column to a `USING` list.

Both the direct search and the rewrite with a binding relation can use
file tables on either side. See [ASOF execution](select.md#asof-join) for
when the join starts reading the right table.

## Reading a file once for several outer rows

Suppose `requests` contains upper limits `2, 4, 4`. The readings in a
Parquet file have times `7, 9` and values `1, 3`, respectively.

```sql
SET datafusion.optimizer.enable_top_down_decorrelation = true;

SELECT o.hi, (SELECT count(*) FROM readings i WHERE i.v < o.hi) AS n
FROM requests o
ORDER BY o.hi;

RESET datafusion.optimizer.enable_top_down_decorrelation;
```

The two requests for `4` can share one count. DataFusion saves the request
rows, computes results for the distinct limits `2` and `4`, then joins
those results back to all three requests. The result is `(2, 1)`,
`(4, 2)`, `(4, 2)`.

Each table needs one scan. A scan can read multiple files and partitions.
If there are no requests, the inner scan never starts. Planning can still
read file metadata and report an error. Saving the outer rows consumes
memory and can spill to disk.

## Grouping by the inner key

When a scalar subquery matches on equality, DataFusion can sometimes group
the inner rows by key before joining them to the outer rows. Here both
requests for key `1` get a count of `2`. Key `2` has no matches, so its
count is `0`.

```sql
SET datafusion.optimizer.enable_top_down_decorrelation = true;

SELECT o.k, (SELECT count(*) FROM (VALUES (1), (1), (3)) AS i(k)
             WHERE i.k = o.k) AS n
FROM (VALUES (1), (1), (2)) AS o(k)
ORDER BY o.k;

RESET datafusion.optimizer.enable_top_down_decorrelation;
```

Grouping the whole input would also count key `3`, which no request uses.
DataFusion checks that evaluating the extra groups is safe. It uses row
estimates to decide whether to group all keys or only the requested ones.
An in-memory table can grow after planning, so the scan can return more
rows than the optimizer estimated.

## Reconstructing a lateral comparison

You can use `plan_to_sql` before or after optimization. The original
plan can still contain a correlated query. The optimized plan can
share a binding relation between several readers. To run SQL that
contains `AS MATERIALIZED`, set `datafusion.sql_parser.dialect` to
`'PostgreSQL'` in the session that parses the SQL.

Suppose the readings at times `7` and `9` have values `2` and `3`. A request
at time `10` with a limit of `6` must match time `7` in this query.

```sql
SET datafusion.optimizer.enable_top_down_decorrelation = true;

SELECT l.id, r.ts
FROM (VALUES (1, 10, 6)) AS l(id, ts, hi)
ASOF JOIN LATERAL (
  SELECT i.ts, i.v * 2 AS v
  FROM (VALUES (7, 2), (9, 3)) AS i(ts, v)
  WHERE i.v * 2 < l.hi
) AS r MATCH_CONDITION (l.ts >= r.ts);

RESET datafusion.optimizer.enable_top_down_decorrelation;
```

The optimized join can compare the limit with the projected `v`.
When `plan_to_sql` reconstructs the query, it puts that projection inside
the lateral input so the filter sees `4` and `6`. Reading the original
`v` instead would let both readings through and return time `9`.

In DataFusion's [protobuf plans](../../library-user-guide/upgrading/index.md#asof-eligibility-bounds),
the optimized logical join and its physical join both use `AsOfJoinWithBounds`.
The list contains one comparison, `l.hi > r.v`. If the request also supplies
a lower limit `lo`, adding `AND i.v * 2 >= l.lo` to the filter puts
`l.lo <= r.v` in the same list. The time comparison `l.ts >= r.ts` stays
in the join's match condition.

The request and the reading can both supply a column named `id`.
For a projection such as `SELECT r.id, l.id, l.hi AS c0`, the reconstructed
query must keep both values in that order. Each input keeps its own
qualifier. Names that the unparser assigns to intermediate columns stay
inside the query.

Even when the optimizer knows there are no readings, SQL must resolve the
time and comparison columns before it can run the join. A typed projection
with `LIMIT 0` supplies those columns and no rows. An empty right input
leaves each request with a `NULL` time. An empty left input returns no rows.

The [ASOF extension](../../library-user-guide/upgrading/index.md#asof-joins-in-substrait)
can carry the optimized join or the original lateral query. For the
original query, enable top-down decorrelation on both sessions. In this
example, `sql` is the `SELECT` above. The reader returns time `7`.

```rust
use datafusion::prelude::SessionContext;
use datafusion_substrait::logical_plan::{
    consumer::from_substrait_plan, producer::to_substrait_plan,
};

let writer = SessionContext::new();
let reader = SessionContext::new();
for session in [&writer, &reader] {
    session
        .sql("SET datafusion.optimizer.enable_top_down_decorrelation = true")
        .await?;
}

let plan = writer.sql(sql).await?.into_unoptimized_plan();
let wire = to_substrait_plan(&plan, &writer.state())?;

let decoded = from_substrait_plan(&reader.state(), &wire).await?;
let rows = reader.execute_logical_plan(decoded).await?.collect().await?;
```

Register any named tables in the receiving session. DataFusion checks
the boundedness of the physical plans those providers produce.
If the sender already produced a direct join, the reader can run it with
top-down decorrelation disabled.

### Scanning the result of a table function

Suppose `observations(42)` returns a provider for one sensor. In the
query above, the right side can read that provider once if it allows a
single bounded scan. DataFusion resolves the call during planning. The
join waits for a request before reading observations. A rewrite that
needs to repeat the scan must establish that permission separately.

This differs from `LATERAL generate_series(1, o.n)`, which expands a
different range for each outer row. A scan of `observations(42)` keeps
the registered name and arguments so that reconstructed SQL calls the
same function. Replanning that SQL requires a compatible registration.

The default Substrait writer cannot carry the provider returned by the
call. It rejects the scan because a named table such as `"observations()"`
could contain unrelated rows. To transfer the scan, use
[logical protobuf with a provider codec](../../library-user-guide/upgrading/index.md#table-function-scans)
or implement `SubstraitProducer::handle_table_scan` with a matching reader.

## Reading a membership result

A mark join adds a Boolean to each request. The same row can use that
value in a filter and in a `CASE` expression. In this query, the first
request matches, so `CASE` never tries to cast `'bad'`. The second request
has a matching key but the only value for that key is `NULL`. Its
membership result is unknown. It passes `IS NOT FALSE` and uses the
`ELSE` arm. The third request has no matching key and fails the filter.

```sql
SET datafusion.optimizer.enable_top_down_decorrelation = true;

SELECT x.id, x.found,
       CASE WHEN x.found THEN 7 ELSE CAST(x.txt AS BIGINT) END AS n
FROM (
  SELECT o.id, o.txt, o.k IN (
    SELECT i.v FROM (VALUES (1, 1), (2, NULL)) i(k, v) WHERE i.k = o.k
  ) AS found
  FROM (VALUES (1, 1, 'bad'), (2, 2, '222'), (3, 3, '333')) o(id, k, txt)
) x
WHERE x.found IS NOT FALSE
ORDER BY x.id;

RESET datafusion.optimizer.enable_top_down_decorrelation;
```

When the optimized plan has already computed a mark, `plan_to_sql` can
project it once and let the enclosing query read that column. Copying the
membership test into each clause could run it twice. Putting it only inside
a conditional branch could skip it entirely. The cast still belongs in the
`ELSE` arm. The two output rows are `(1, true, 7)` and `(2, NULL, 222)`.

## Keeping columns with the same name

Both output columns below are named `mark`. The first comes from `b` and
the second from `a`. In DataFusion, the unnamed subquery preserves the
qualifiers on those columns. Giving the subquery a table alias would hide
`a` and `b` from the outer query.

```sql
SET datafusion.optimizer.enable_top_down_decorrelation = true;

CREATE TABLE lookup_keys AS SELECT * FROM (VALUES ('4')) t(s);

SELECT b.mark, a.mark
FROM (
  SELECT a.mark, b.mark,
         EXISTS (SELECT 1 FROM lookup_keys i WHERE CAST(i.s AS BIGINT) = b.mark) AS found
  FROM (VALUES (1), (2)) a(mark)
  CROSS JOIN (VALUES (3), (4)) b(mark)
)
WHERE a.mark = 1 OR found
ORDER BY a.mark, b.mark;

DROP TABLE lookup_keys;

RESET datafusion.optimizer.enable_top_down_decorrelation;
```

The rows are `(3, 1)`, `(4, 1)` and `(4, 2)`. The filter reads `found`,
but the result has only the two selected columns, even with `LIMIT 0`.
When reconstructing SQL, `plan_to_sql` checks the width of the SELECT
list against the logical output. Width alone cannot detect a swap of
these two columns. Their values distinguish them.

## Reconstructing an ordered group

For each request, `DISTINCT ON` groups both signed zeros together. The
ascending sort still places `-0.0` before `+0.0`, so this query returns
`(1, 2)` and `(2, 2)`.

```sql
SET datafusion.optimizer.enable_top_down_decorrelation = true;

SELECT o.id, s.v
FROM (VALUES (1, 7), (2, 7)) AS o(id, k)
CROSS JOIN LATERAL (
  SELECT DISTINCT ON (i.p) i.v
  FROM (VALUES (7, CAST('0' AS DOUBLE), 1), (7, CAST('-0' AS DOUBLE), 2)) AS i(k, p, v)
  WHERE i.k = o.k
  ORDER BY i.p, i.v
) AS s
ORDER BY o.id;

RESET datafusion.optimizer.enable_top_down_decorrelation;
```

The original plan keeps `DISTINCT ON`. The optimizer can replace it with
a window that numbers rows within each binding and group. To reconstruct
that window, `plan_to_sql` uses a `CASE` expression in `PARTITION BY` to
give both zeros the same key. It leaves `ORDER BY i.p, i.v` on the
original values. Using the same key for sorting would let `v = 1` win.

## Supported plans and limits

- To collect all distinct bindings, DataFusion must know that the input
  will finish. It can use `VALUES`, in-memory snapshots and ordinary
  Parquet, Arrow IPC, CSV, JSON and Avro file listings. A file written in
  Arrow's streaming format still has an end. A live feed may never finish.
  Some equality-correlated `EXISTS` queries can use a streaming semi join.
- For a single outer row, a correlated `EXISTS` can finish as soon as it
  finds a match in a live feed. A scalar lookup can raise a cardinality
  error on the second match. With just one match, the lookup may have to
  wait for the feed to end.
- A `StreamingTable` can supply a finite input. Use `with_infinite_table(true)`
  to tell the optimizer that a feed may never finish. A custom provider
  may first report an unbounded stream in its physical scan. Before
  execution, DataFusion checks the physical input's `Boundedness` and
  rejects an unbounded input to a materialized binding relation or ASOF
  join. An unrelated stream in another branch of `UNION ALL` can still run.
- A finite scan can fail or consume its input. DataFusion can reuse the
  rows it saves without assuming it can open that scan speculatively
  or repeat it at each step of a recursive query.
- In supported correlated grouping, an empty binding still contributes an empty
  grouping set. An ordered slice applies independently to each binding. See
  the examples in [correlated subqueries](subqueries.md#correlated-subqueries).
- A supported scalar subquery can run when its `CASE` arm is selected. A scalar
  subquery that returns more than one row raises an error when evaluated. For
  a conditional `EXISTS`, the optimizer can also request up to one inner row
  when `CASE` reaches that expression. This keeps a potentially failing
  predicate inside the selected branch. See the example in
  [scalar subqueries](subqueries.md#scalar-subqueries).
- Queries outside the pass's supported forms may use the existing optimizer or
  receive a planning error. `EXPLAIN` shows the resulting plan after the option
  is enabled. `EXPLAIN ANALYZE` runs the same rewrite on the query it measures.
  Plan representations and node names can change.
