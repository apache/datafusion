<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements
-->

# Top-down decorrelation

A correlated subquery uses values from an outer row. For example, a
lookup might ask for the largest reading for each requested key.
**Decorrelation** lets DataFusion answer several requests with a join.
This can save work when many rows request the same key.

The experimental [configuration option](../configs.md)
`datafusion.optimizer.enable_top_down_decorrelation` defaults to `false`.
Use `SET` to enable it for the session and `RESET` to restore the default.

## Independent subqueries in a SELECT list

The tuple of outer values a subquery reads is its **binding**. Here the
lookup uses just `o.x`. The other subquery reads no outer values and returns
`7` for every row.

```sql
SET datafusion.optimizer.enable_top_down_decorrelation = true;

SELECT o.x,
       (SELECT v FROM (VALUES (1, 10), (1, 11), (2, 20), (NULL, 30)) AS i(k, v)
        WHERE i.k = o.x ORDER BY v DESC LIMIT 1) AS answer,
       (SELECT 7) AS other
FROM (VALUES (1), (1), (2), (3), (NULL)) AS o(x)
ORDER BY o.x NULLS LAST;

RESET datafusion.optimizer.enable_top_down_decorrelation;
```

The lookup orders the matches for each key and takes the first one.
Both requests for `1` get `11`, and the request for `2` gets `20`.
The lookup returns `NULL` for the missing key `3` and for the `NULL` key.
The predicate `i.k = o.x` cannot match two nulls.

The top-down rewrite can collect distinct bindings from the outer
query and use them to restrict the inner query. It joins each result
back to **every** row with that binding. Two nulls identify the same
binding in this join. The lookup itself still uses ordinary equality.

DataFusion can choose a different plan for each independent subquery.
It tries a top-down rewrite first. It can also use the existing join
rules when they preserve the result and the evaluation order the query
requires. Otherwise, a supported scalar or predicate can run on demand
with the values of the row that requests it.

## Which rows need a result?

A `CASE` arm needs a value only on rows that select it. `COALESCE`
stops at the first non-null argument. Here `false` already answers the
second request, so the division never runs for `o.x = 2`.

```sql
SET datafusion.optimizer.enable_top_down_decorrelation = true;

SELECT o.x, COALESCE(o.answer, EXISTS (
  SELECT 1 FROM generate_series(1, 2) AS i(k)
  WHERE i.k = o.x AND 10 / (o.x - 2) <> 0
)) AS hit
FROM (VALUES (1, NULL), (2, false), (3, NULL)) AS o(x, answer)
ORDER BY o.x;

RESET datafusion.optimizer.enable_top_down_decorrelation;
```

The results are `true`, `false` and `false`. Change `(2, false)` to
`(2, NULL)` and the second request reaches the division by zero.
An aggregate's `FILTER` can also skip a row before its argument runs.

Use an explicit `CASE` to guard a calculation in a filter. DataFusion can
reorder the terms of a `WHERE` conjunction. A `WHERE` disjunction can
use a join that reads both inputs even when one term suffices.

### A scalar inside a comparison

The scalar on the left of `IN` reads `o.x`. The list on the right depends
on `o.y`. The two rows with `x = 1` look up the same value, `11`, and
compare it with different lists.

```sql
SET datafusion.optimizer.enable_top_down_decorrelation = true;

SELECT o.x, o.y, CASE WHEN o.x = 2 THEN false ELSE
  (SELECT p.v FROM (VALUES (1, 11), (2, 20), (2, 21)) AS p(k, v)
   WHERE p.k = o.x)
  IN (SELECT i.v FROM (VALUES (1, 10), (1, 11), (2, 20), (3, NULL)) AS i(k, v)
      WHERE i.k = o.y)
END AS found
FROM (VALUES (1, 1), (2, 2), (1, 3), (NULL, 4)) AS o(x, y)
ORDER BY o.y;

RESET datafusion.optimizer.enable_top_down_decorrelation;
```

In order of `y`, the answers are `true`, `false`, `NULL` and `false`.
The second row skips a lookup that would return both `20` and `21`.
Changing the guard to `o.x = 1` makes that lookup run and raises
`Scalar subquery returned more than one row`.

The third list contains only a `NULL`, so the comparison is unknown.
The fourth list is empty, so `IN` is false. If evaluated, the scalar
would return `NULL` because no key matches `o.x`.

### Computing grouping keys

The correlated filter selects rows before `GROUP BY` computes the keys.
The surrounding `IN` tests the output of that grouping.

```sql
SET datafusion.optimizer.enable_top_down_decorrelation = true;

SELECT o.x, 1 IN (
  SELECT k FROM generate_series(1, 3) AS i(k)
  WHERE k < o.x
  GROUP BY k, 10 / (k - 2)
) AS found
FROM (VALUES (1), (2)) AS o(x)
ORDER BY o.x;

RESET datafusion.optimizer.enable_top_down_decorrelation;
```

For `x = 1` no row passes the filter, so the answer is `false`. For
`x = 2` only `k = 1` passes and the answer is `true`. Adding a request
for `3` admits `k = 2` and raises a division error. Even though `1`
matches, the subquery still has to group the other row.

A calculation that supplies neither a grouping key nor a value the
query reads can be omitted. For example, a derived table can compute
`p` from `k`. Grouping by `k` alone can skip an unused `p`. Listing `p`
in `GROUP BY` requires it even if the query returns only `k`.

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

## Following a join key through a rename

A `LATERAL` subquery can use a column from the table to its left.
Here the filter compares `u.a` with `t.a`. The subquery returns the
matching key under a new name, `xa`.

```sql
SET datafusion.optimizer.enable_top_down_decorrelation = true;

SELECT t.a, l.xa
FROM (VALUES (1), (1), (2), (3)) AS t(a)
CROSS JOIN LATERAL (
  SELECT x.a AS xa
  FROM (
    SELECT u.a, u.b
    FROM (VALUES (1, 10), (1, 11), (3, 30)) AS u(a, b)
    WHERE u.a = t.a
  ) AS x
) AS l
ORDER BY t.a, l.xa;

RESET datafusion.optimizer.enable_top_down_decorrelation;
```

Each of the two rows with `t.a = 1` matches both rows with `u.a = 1`.
The result contains four copies of `(1, 1)` and one `(3, 3)`.
There is no match for `2`.

The optimizer can move the comparison into an inner join. It follows
the value of `u.a` through `x.a` to `l.xa`, so the join condition is
`t.a = l.xa`. Both inputs already supply the values the join needs.
There is no need to collect distinct bindings first.

Change `x.a AS xa` to `x.b AS xa`. The result now contains two copies
each of `(1, 10)` and `(1, 11)`, and one `(3, 30)`. Comparing `t.a` to
`l.xa` would lose every match. DataFusion carries `x.a` in a separate
column for the join and leaves it out of the result.

Keep `x.b AS xa` and add `ORDER BY x.b DESC LIMIT 1` immediately
after `) AS x`. Now the filter must run **before the limit**. Each
request for `1` gets `11`, and the request for `3` gets `30`. Applying
the limit to all of `u` first would keep only `30` and lose both
matches for `1`. DataFusion keeps the limit
[per binding](#independent-subqueries-in-a-select-list).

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

For `o.x IS NULL`, every term is `NULL`, so `SUM` returns `NULL`. Adding
`WHERE m.x <= o.x` to the query over `m` changes the first sum to `2`.
Only `m.x = 1` qualifies for that request.

The scalar subquery containing the call still has its own row count. Adding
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

### Counting duplicate keys

A set operation can also supply the keys that a correlated subquery
counts. Here the series produces the keys `1, NULL, 1`. The intersection
keeps one copy of each distinct key because the right input has one of each.

```sql
SET datafusion.optimizer.enable_top_down_decorrelation = true;

SELECT o.x, (SELECT count(*) FROM (
  SELECT NULLIF(abs(v), 0) AS k FROM generate_series(-1, 1) AS t(v)
  INTERSECT ALL VALUES (NULL), (1)
) AS i WHERE i.k IS NOT DISTINCT FROM o.x) AS n
FROM (VALUES (NULL), (1), (1), (2)) AS o(x)
ORDER BY o.x NULLS FIRST;

RESET datafusion.optimizer.enable_top_down_decorrelation;
```

The counts are `1, 1, 1, 0`. Removing the `INTERSECT ALL` line gives
`1, 2, 2, 0`. Replacing `INTERSECT ALL` with `EXCEPT ALL` gives
`0, 1, 1, 0`.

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

A scan can also supply nullable keys. DataFusion can group the scan
once when it can safely read the whole input and each request can match
at most one group.

```sql
SET datafusion.optimizer.enable_top_down_decorrelation = true;

SELECT o.k, (SELECT count(*) FROM (
  SELECT NULLIF(v % 3, 0) AS k FROM generate_series(1, 6) AS r(v)
) AS i WHERE i.k IS NOT DISTINCT FROM o.k) AS n
FROM (VALUES (1), (1), (4), (NULL)) AS o(k)
ORDER BY o.k NULLS LAST;

RESET datafusion.optimizer.enable_top_down_decorrelation;
```

Both requests for `1` have two matches. Key `4` is absent and gets zero.
The `NULL` key identifies a real group because `3` and `6` both produce
`NULL`. With `IS NOT DISTINCT FROM` the count is two. Replacing the
predicate with `i.k = o.k` gives zero for that request.

Grouping can save repeated scans even when the count appears in an
addition or as the first argument of `COALESCE`. The extra planning
and grouping can cost more than they save for a few requests. A filter,
an unused output column or a conditional expression can leave few rows
that need the calculation. Use `EXPLAIN` to inspect the plan and
`EXPLAIN ANALYZE` to run it.

## Sharing an ordered input

The placement of `LIMIT` and `OFFSET` determines what each request can
see. In the [per-key lookup](#independent-subqueries-in-a-select-list),
`LIMIT 1` applies after matching the key. Here every request reads the
same five rows. The comparison happens **after** the inner query sorts
the values, skips `9` and keeps `8` through `4`.

```sql
SET datafusion.optimizer.enable_top_down_decorrelation = true;

SELECT o.k, (SELECT sum(i.v) FROM (
  SELECT NULLIF(v % 4, 0) AS k, v FROM generate_series(0, 9) AS r(v)
  ORDER BY v DESC LIMIT 5 OFFSET 1
) AS i WHERE i.k IS NOT DISTINCT FROM o.k) AS total
FROM (VALUES (NULL), (1), (3), (4)) AS o(k)
ORDER BY o.k NULLS FIRST;

RESET datafusion.optimizer.enable_top_down_decorrelation;
```

The `NULL` request gets `8 + 4 = 12`. Keys `1` and `3` get `5` and `7`.
No row matches `4`, so its sum is `NULL`. Moving the comparison inside
the ordered query would select a different set of rows. The sort key
matters even when the query omits it from the output. See the
[per-key `OFFSET` example](subqueries.md#correlated-subqueries).

### How long the saved rows last

A finite source may supply its rows only once. When a subquery needs
several passes over an independent input that can safely run to completion,
DataFusion can save the rows in a **materialized common table expression
(CTE)**. This read is lazy. It starts on the first request and finishes
before that request gets any rows. With no requests the CTE can stay idle.

Here DataFusion can save the five rows once and scan them again for
each requested key. A new execution starts with no saved rows. A CTE
that itself depends on outer values belongs to
[the query that declares it](subqueries.md#correlated-subqueries).

Completing a read can expose an error in a later batch even if the
first batch already contained a match. The saved rows can spill to disk.
If DataFusion cannot retain required rows in memory or on disk, it
reports a resource error.

DataFusion can also cache a repeatable scalar result or build a lookup
for equality tests on an in-memory snapshot. It can skip either
optimization under memory pressure. A lookup still distinguishes
`EXISTS` from a scalar. Given two matching rows, `EXISTS` returns true
and a scalar that selects `true` twice raises a cardinality error.

### Live inputs

For a single request, `EXISTS` can finish on its first match. A scalar
can report an error on its second match. With only one match it may
need to wait for the stream to end. A comparison can also finish early.
For example, `1 > ALL` is false as soon as it sees `1`, even if an earlier
row was `NULL`. A lone `NULL` leaves the answer unknown at end of input.

Suppose a feed sends `1`, then `2` and stays open. A `LIMIT 2` on the
feed lets a following sort finish. Sorting those two rows in descending
order and applying `OFFSET 1` leaves `1`. Two requests for `1` can each
count one match, and a request for `2` counts zero. A shared `LIMIT 3`
can leave all three requests waiting for the next row.

A limit on **each key's matches** cannot make a stream restartable.
If a later call would need to read the same live input from the start,
DataFusion can report
`A repeated dependent subquery cannot reopen an unbounded input`.
`OFFSET` alone leaves a stream unbounded. A blocking `COUNT` over that
stream can fail physical planning even in a `CASE` arm that no row selects.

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

- To collect all distinct bindings, DataFusion needs an input that will
  finish. It can use `VALUES`, in-memory snapshots and ordinary Parquet,
  Arrow IPC, CSV, JSON and Avro file listings. An Arrow file in streaming
  format still has an end. Some equality-correlated `EXISTS` queries can
  use a streaming semi join.
- A `StreamingTable` can supply a finite input. Use `with_infinite_table(true)`
  for a live feed. A custom provider can first report an unbounded input
  in its physical scan. DataFusion rejects an unbounded input to a
  materialized binding relation or an ASOF join before execution.
  A separate branch of `UNION ALL` can still stream.
- A guarded scalar can work in `WHERE` and fail planning in a parent
  join's `ON` clause. Moving the condition from `ON` to `WHERE` in a
  left join can remove unmatched rows. An outer reference in a join
  **inside** the scalar can still work.
- DataFusion can reject a plan that would require finishing an input
  the caller could stop reading early. For example, replacing `sum(i.v)`
  with `i.v` in the [ordered example](#sharing-an-ordered-input) fails
  planning. DataFusion cannot establish that a scalar needs all five
  rows. A second match is enough to report a cardinality error.
- `EXPLAIN` can show a logical plan even if the physical planner cannot
  execute it, for example with a dynamic `LIMIT` in a correlated subquery.

### SQL and Protobuf

Running a query, generating SQL with `plan_to_sql` and serializing the
plan have different requirements. If you need the SQL, keep the original
logical plan. An optimized plan can contain a per-row scalar with no
outer column to express that dependency in SQL. A `GROUPING` expression
can also become operations on an internal grouping ID that the SQL
writer cannot render.

A reconstructed `SELECT` carries no session settings. Enable top-down
decorrelation in the receiving session for queries that rely on it.
A disabled session can reject an outer reference or evaluate a division
in a skipped branch.
Use the PostgreSQL parser for `AS MATERIALIZED`. Other engines can differ
in how often they evaluate volatile expressions.

DataFusion's native logical and physical Protobuf formats support many
rewrites to joins. They cannot encode a dependent scalar that still needs
its caller's values at execution. The same restriction applies to their
JSON representations.
