<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements
-->

# Subqueries

Subqueries (also known as inner queries or nested queries) are queries within
a query.
Subqueries can be used in `SELECT`, `FROM`, `WHERE`, and `HAVING` clauses.

The examples below are based on the following tables.

```sql
SELECT * FROM x;

+----------+----------+
| column_1 | column_2 |
+----------+----------+
| 1        | 2        |
+----------+----------+
| 2        | 4        |
+----------+----------+
```

```sql
SELECT * FROM y;

+--------+--------+
| number | string |
+--------+--------+
| 1      | one    |
+--------+--------+
| 2      | two    |
+--------+--------+
| 3      | three  |
+--------+--------+
| 4      | four   |
+--------+--------+
```

## Subquery operators

- [[ NOT ] EXISTS](#-not--exists)
- [[ NOT ] IN](#-not--in)
- [ANY and ALL](#any-and-all)

### [ NOT ] EXISTS

`EXISTS` is true if the subquery returns at least one row, even a row
containing only `NULL`. `NOT EXISTS` is true if the subquery returns no
rows. Neither test returns `NULL`. For a
[correlated subquery](#correlated-subqueries), the answer can differ for
each outer row.

```sql
[NOT] EXISTS (subquery)
```

For supported bounded `EXISTS` queries, the experimental
`datafusion.optimizer.enable_top_down_decorrelation` option can use a semi join
directly when the subquery's equality predicates establish a matching local
column for each outer reference. In the following example, `i.a = i.b` and
`i.b = o.k` establish that `i.a` can supply the match for `o.k`. The query
returns two `red` rows, preserving both outer occurrences.

```sql
SET datafusion.optimizer.enable_top_down_decorrelation = true;

SELECT o.k
FROM (VALUES ('red'), ('blue'), ('red'), (NULL)) AS o(k)
WHERE EXISTS (
    SELECT 1
    FROM (VALUES ('red', 'red'), ('blue', 'green'), ('blue', NULL)) AS i(a, b)
    WHERE i.a = i.b AND i.b = o.k
);

RESET datafusion.optimizer.enable_top_down_decorrelation;
```

With the experimental option enabled, a simple `EXISTS` can skip an unused
scalar expression in its select list. The first query below returns `true`.
The second raises a scalar cardinality error because `INTERSECT` compares the
projected values.

```sql
SET datafusion.optimizer.enable_top_down_decorrelation = true;

SELECT EXISTS (SELECT (SELECT v FROM (VALUES (1), (2)) AS s(v)));

SELECT EXISTS (
    SELECT (SELECT v FROM (VALUES (1), (2)) AS s(v))
    INTERSECT SELECT 1
);

RESET datafusion.optimizer.enable_top_down_decorrelation;
```

### [ NOT ] IN

`IN` is true if any comparison finds a match. It is false if every
comparison is false. If there is no match and at least one comparison
is unknown, the result is `NULL`. `NOT IN` reverses true and false and
leaves `NULL` unchanged.

```sql
expression [NOT] IN (subquery|list-literal)
(expression[, ...]) [NOT] IN (subquery)
```

The tuple form compares each tuple element with the subquery column at the
same position, so the subquery must return one column per element.

An empty subquery gives `IN` no values to compare, so `IN` is false and
`NOT IN` is true even for a `NULL` input. The following query returns
`NULL`, `true`, `true` and `false`, in that order.

```sql
SET datafusion.optimizer.enable_top_down_decorrelation = true;

SELECT NULL NOT IN (SELECT 1) AS unknown_result,
       NULL NOT IN (SELECT 1 WHERE false) AS empty_result,
       EXISTS (SELECT NULL) AS one_row,
       EXISTS (SELECT NULL WHERE false) AS no_rows;

RESET datafusion.optimizer.enable_top_down_decorrelation;
```

#### ANY and ALL

For a scalar value, `= ANY` has the same meaning as `IN`. In this example
`matched` is `NULL` for `k = 1` and false for `k = 2`, whose subquery is empty.

```sql
SET datafusion.optimizer.enable_top_down_decorrelation = true;

SELECT o.k, o.k = ANY (
    SELECT i.v
    FROM (VALUES (1, CAST(NULL AS BIGINT))) AS i(k, v)
    WHERE i.k = o.k
) AS matched
FROM (VALUES (1), (2)) AS o(k)
ORDER BY o.k;

RESET datafusion.optimizer.enable_top_down_decorrelation;
```

One true comparison makes `ANY` true. One false comparison makes `ALL`
false. If no comparison decides the result and at least one is unknown,
the result is `NULL`.
Here the first group contains `NULL` and `1`. The comparison `1 > 1`
makes `ALL` false. The second group contains only a `NULL`, so the
answer is unknown. The third group is empty, so `ALL` is true.

```sql
SET datafusion.optimizer.enable_top_down_decorrelation = true;

SELECT o.k, 1 > ALL (
  SELECT i.v FROM (VALUES (1, NULL), (1, 1), (2, NULL)) AS i(k, v)
  WHERE i.k = o.k
) AS larger
FROM (VALUES (1), (2), (3)) AS o(k)
ORDER BY o.k;

RESET datafusion.optimizer.enable_top_down_decorrelation;
```

#### Examples

```sql
SELECT * FROM x WHERE column_1 IN (1,3);

+----------+----------+
| column_1 | column_2 |
+----------+----------+
| 1        | 2        |
+----------+----------+
```

```sql
SELECT * FROM x WHERE column_1 NOT IN (1,3);

+----------+----------+
| column_1 | column_2 |
+----------+----------+
| 2        | 4        |
+----------+----------+
```

#### `IN` with tuple-like values and `NULL`

For tuple-like values, `IN` uses DataFusion's struct equality semantics:

```sql
SELECT (1, 1) IN ((1, NULL));
-- false

SELECT (1, NULL) IN ((1, NULL));
-- true
```

A tuple compared with a subquery instead follows SQL row comparison: two rows
are equal when every element pair is equal, and the comparison is UNKNOWN
(`NULL`) when no element pair differs but at least one involves a `NULL`. So
the same values compared with a subquery give `NULL`, and `NOT IN` keeps a row
only when every subquery row differs from it in some non-`NULL` element:

```sql
SELECT (1, NULL) IN (SELECT 1, NULL);
-- NULL

SELECT (NULL, 1) NOT IN (SELECT 2, 3);
-- true
```

## SELECT clause subqueries

Use a [scalar subquery](#scalar-subqueries) to return one value in the
`SELECT` list. To project a Boolean result, use a predicate such as
`EXISTS` or `IN`. The subquery inside that predicate can return many rows.

```sql
SELECT [expression1[, expression2, ..., expressionN],] (<subquery>)
```

**Note**: `SELECT` clause subqueries can be used as an alternative to `JOIN`
operations.

### Example

```sql
SELECT
  column_1,
  (
    SELECT
      first_value(string)
    FROM
      y
    WHERE
      number = x.column_1
  ) AS "numeric string"
FROM
  x;

+----------+----------------+
| column_1 | numeric string |
+----------+----------------+
|        1 | one            |
|        2 | two            |
+----------+----------------+
```

## FROM clause subqueries

`FROM` clause subqueries return a set of results that is then queried and
operated on by the outer query.

```sql
SELECT expression1[, expression2, ..., expressionN] FROM (<subquery>)
```

To reference columns from other tables in the same `FROM` clause, use [`LATERAL JOIN`](select.md#lateral-join).

### Example

The following query returns the average of maximum values per room.
The inner query returns the maximum value for each field from each room.
The outer query uses the results of the inner query and returns the average
maximum value for each field.

```sql
SELECT
  column_2
FROM
  (
    SELECT
      *
    FROM
      x
    WHERE
      column_1 > 1
  );

+----------+
| column_2 |
+----------+
|        4 |
+----------+
```

## WHERE clause subqueries

`WHERE` keeps rows whose predicate is true. A false or unknown result
removes the row.
The `WHERE` clause supports correlated and non-correlated subqueries
as well as scalar and non-scalar subqueries (depending on the operator used
in the predicate expression).

```sql
SELECT
  expression1[, expression2, ..., expressionN]
FROM
  <measurement>
WHERE
  expression operator (<subquery>)
```

**Note:** `WHERE` clause subqueries can be used as an alternative to `JOIN`
operations.

### Examples

#### `WHERE` clause with scalar subquery

The following query returns all rows with `column_2` values above the average
of all `number` values in `y`.

```sql
SELECT
  *
FROM
  x
WHERE
  column_2 > (
    SELECT
      AVG(number)
    FROM
      y
  );

+----------+----------+
| column_1 | column_2 |
+----------+----------+
|        2 |        4 |
+----------+----------+
```

#### `WHERE` clause with non-scalar subquery

Use `EXISTS` or `NOT EXISTS` to test whether a subquery returns rows,
regardless of how many columns it returns. Use `IN`, `NOT IN`, `ANY` or
`ALL` to compare values. The subquery must return one column for each
value being compared.

The following query returns all rows with `column_2` values in table `x` that
are in the list of numbers with string lengths greater than three from table
`y`.

```sql
SELECT
  *
FROM
  x
WHERE
  column_2 IN (
    SELECT
      number
    FROM
      y
    WHERE
      length(string) > 3
  );

+----------+----------+
| column_1 | column_2 |
+----------+----------+
|        2 |        4 |
+----------+----------+
```

### `WHERE` clause with correlated subquery

The following query returns rows with `column_2` values from table `x` greater
than the average `string` value length from table `y`.
The subquery in the `WHERE` clause uses the `column_1` value from the outer
query to return the average `string` value length for that specific value.

```sql
SELECT
  *
FROM
  x
WHERE
  column_2 > (
    SELECT
      AVG(length(string))
    FROM
      y
    WHERE
      number = x.column_1
  );

+----------+----------+
| column_1 | column_2 |
+----------+----------+
|        2 |        4 |
+----------+----------+
```

## HAVING clause subqueries

`HAVING` keeps groups whose predicate is true. The predicate can compare
an aggregate with the result of a subquery.
The `HAVING` clause supports correlated and non-correlated subqueries
as well as scalar and non-scalar subqueries (depending on the operator used
in the predicate expression).

```sql
SELECT
  aggregate_expression1[, aggregate_expression2, ..., aggregate_expressionN]
FROM
  <measurement>
WHERE
  <conditional_expression>
GROUP BY
  column_expression1[, column_expression2, ..., column_expressionN]
HAVING
  expression operator (<subquery>)
```

### Examples

The following query calculates the averages of even and odd numbers in table `y`
and returns the averages that are equal to the maximum value of `column_1`
in table `x`.

#### `HAVING` clause with a scalar subquery

```sql
SELECT
  AVG(number) AS avg,
  (number % 2 = 0) AS even
FROM
  y
GROUP BY
  even
HAVING
  avg = (
    SELECT
      MAX(column_1)
    FROM
      x
  );

+-------+--------+
|   avg | even   |
+-------+--------+
|     2 | false  |
+-------+--------+
```

#### `HAVING` clause with a non-scalar subquery

Use [subquery operators](#subquery-operators) in `HAVING` to test a group
against the rows returned by another query.

The following query calculates the averages of even and odd numbers in table `y`
and returns the averages that are in `column_1` of table `x`.

```sql
SELECT
  AVG(number) AS avg,
  (number % 2 = 0) AS even
FROM
  y
GROUP BY
  even
HAVING
  avg IN (
    SELECT
      column_1
    FROM
      x
  );

+-------+--------+
|   avg | even   |
+-------+--------+
|     2 | false  |
+-------+--------+
```

## Subquery categories

Subqueries can be categorized as one or more of the following based on the
behavior of the subquery:

- [correlated](#correlated-subqueries) or
  [non-correlated](#non-correlated-subqueries)
- [scalar](#scalar-subqueries) or [non-scalar](#non-scalar-subqueries)

### Correlated subqueries

A **correlated** subquery reads one or more columns from an enclosing
query. The outer values it reads form a **binding**. Several outer rows
can have the same binding. DataFusion can use a join to compute a shared
result or evaluate a subquery for the rows that need it.

The experimental [top-down decorrelation option](top-down-decorrelation.md)
is off by default. The guide shows how DataFusion handles
[conditional expressions](top-down-decorrelation.md#which-rows-need-a-result),
[repeated reads](top-down-decorrelation.md#sharing-an-ordered-input) and
[outer references inside LATERAL](top-down-decorrelation.md#outer-references-inside-lateral).

With top-down decorrelation enabled, the grouping sets in a correlated
subquery operate on the rows for the current outer binding. In this example
`ROLLUP` produces a grouped row and a total for key `1`. Key `2` has no
matching rows, so its empty grouping set produces a total with count `0`.
`GROUPING(i.k)` identifies the total rows, and their visible grouping key is
`NULL`.

```sql
SET datafusion.optimizer.enable_top_down_decorrelation = true;

SELECT o.k, g.k AS grouped_key, g.is_total, g.n
FROM (VALUES (1), (2)) AS o(k)
CROSS JOIN LATERAL (
  SELECT i.k, GROUPING(i.k) AS is_total, count(*) AS n
  FROM (VALUES (1), (1)) AS i(k)
  WHERE i.k = o.k
  GROUP BY ROLLUP(i.k)
) AS g
ORDER BY o.k, g.is_total;

RESET datafusion.optimizer.enable_top_down_decorrelation;
```

A correlated set operation compares rows within each outer binding. Here,
`EXCEPT ALL` removes one left row for each right row with the same value.
The two outer rows with key `1` each receive a remaining copy of `7`.

```sql
SET datafusion.optimizer.enable_top_down_decorrelation = true;

SELECT o.id, s.v
FROM (VALUES (10, 1), (20, 1), (30, 2)) AS o(id, k)
CROSS JOIN LATERAL (
  SELECT l.v
  FROM (VALUES (1, 7), (1, 7), (2, 9), (2, 9)) AS l(k, v)
  WHERE l.k = o.k
  EXCEPT ALL
  SELECT r.v
  FROM (VALUES (1, 7), (2, 9)) AS r(k, v)
  WHERE r.k = o.k
) AS s
ORDER BY o.id;

RESET datafusion.optimizer.enable_top_down_decorrelation;
```

Use [ASOF JOIN LATERAL](select.md#asof-join-lateral) when the right-side
filter refers to the ASOF left input. In the example below, the entire
ASOF join sits inside a `CROSS JOIN LATERAL`. Its filter reads `o.upper_v`
from the enclosing query. Each outer binding has its own eligible rows.

At time `10`, the first binding matches time `7`.
The second binding also admits time `9` and chooses it. The third binding
has no eligible predecessor and keeps the left row with `NULL` right fields.

```sql
SET datafusion.optimizer.enable_top_down_decorrelation = true;

SELECT o.id, m.ts, m.v
FROM (VALUES (1, 2), (2, 4), (3, 0)) AS o(id, upper_v)
CROSS JOIN LATERAL (
  SELECT r.ts, r.v
  FROM (VALUES (10)) AS l(ts)
  ASOF JOIN (
    SELECT i.ts, i.v
    FROM (VALUES (7, 1), (9, 3)) AS i(ts, v)
    WHERE i.v < o.upper_v
  ) AS r
  MATCH_CONDITION (l.ts >= r.ts)
) AS m
ORDER BY o.id;

RESET datafusion.optimizer.enable_top_down_decorrelation;
```

In supported bounded correlated subqueries, window partitions, `DISTINCT ON`,
and ordered slices operate on the rows for each outer binding. Window peer
groups and frames follow the window's own `ORDER BY`. Here `LIMIT 1 OFFSET 1`
selects the second row for each key. The inner sort puts missing scores last.
For key `1`, rows `10` and `11` tie on score. Sorting by ID breaks the tie,
so `OFFSET 1` skips row `10` and the query returns `(1, 11)`. Keys `2` and `3`
have fewer than two matches. The left join keeps both with a `NULL` result.

```sql
SET datafusion.optimizer.enable_top_down_decorrelation = true;

SELECT o.k, s.id
FROM (VALUES (1), (2), (3)) AS o(k)
LEFT JOIN LATERAL (
  SELECT i.id
  FROM (VALUES (1, 10, 5), (1, 11, 5), (1, 12, NULL), (2, 20, 8)) AS i(k, id, score)
  WHERE i.k = o.k
  ORDER BY i.score DESC NULLS LAST, i.id
  LIMIT 1 OFFSET 1
) AS s ON TRUE
ORDER BY o.k;

RESET datafusion.optimizer.enable_top_down_decorrelation;
```

A correlated `MATERIALIZED` CTE is evaluated in the scope that declares it.
A reader inside a nested lateral query still reads the declaring scope's result.
In this example each pair of readers sees the same row, even when two outer rows
carry the same key. The PostgreSQL parser dialect enables the `MATERIALIZED` syntax.

```sql
SET datafusion.sql_parser.dialect = 'PostgreSQL';
SET datafusion.optimizer.enable_top_down_decorrelation = true;

SELECT o.id, s.lx, s.ry
FROM (VALUES (1, 10), (2, 20), (3, 20), (4, NULL)) AS o(id, k)
LEFT JOIN LATERAL (
  WITH shared(x, y) AS MATERIALIZED (
    SELECT o.k, o.k + 1 WHERE o.k IS NOT NULL
  )
  SELECT l.x AS lx, r.y AS ry
  FROM shared AS l CROSS JOIN shared AS r
) AS s ON TRUE
ORDER BY o.id;

RESET datafusion.optimizer.enable_top_down_decorrelation;
RESET datafusion.sql_parser.dialect;
```

To see why the scope matters, replace `o.k + 1` with `random()` and
select `l.y AS lx, r.y AS ry`. For each outer row with a non-null key,
both readers see the same sample. Requests `2` and `3` each draw a
sample even though both have key `20`.

When you convert the logical plan back to SQL, `plan_to_sql` emits one
`AS MATERIALIZED` definition for both readers inside `LATERAL`. Each reader
can select different columns. The optimizer can also introduce a materialized
CTE to share outer keys, for example when a lateral ASOF join compares two
different right columns with outer limits.

To run that SQL in DataFusion, select the PostgreSQL parser dialect even if
the original query used the generic dialect. Both the default unparser and
the PostgreSQL unparser emit `AS MATERIALIZED`. Other dialects must opt in to
that syntax. A parser error at `MATERIALIZED` during a round trip can occur
even when the original plan runs successfully. Removing the keyword can
cause the shared query to run more than once.

The default unparser uses `named_struct` for struct constructors so that
DataFusion can read them with either parser. For a window or projection
that uses an internal set comparison key, the unparser can reconstruct
the key from a `Float32` or `Float64` column. It rejects nested keys and
computed arguments that it would have to evaluate twice. See
[the signed-zero example](top-down-decorrelation.md#reconstructing-an-ordered-group).

A correlated set operation makes two different comparisons. In the query
below, `s.k = o.k` selects rows for one request. If either key is NULL,
the row fails that test. Then `INTERSECT` compares the selected values
with the right set. It treats two NULLs as equal.

```sql
SET datafusion.optimizer.enable_top_down_decorrelation = true;

SELECT o.id, t.v
FROM (VALUES (1, 1), (2, 2), (3, 1), (4, 3)) AS o(id, k)
CROSS JOIN LATERAL (
  SELECT s.v FROM (VALUES (1, NULL), (1, NULL), (2, 2), (3, 3)) AS s(k, v)
  WHERE s.k = o.k
  INTERSECT
  SELECT j.v FROM (VALUES (2), (NULL)) AS j(v)
) AS t
ORDER BY o.id;

RESET datafusion.optimizer.enable_top_down_decorrelation;
```

Requests 1 and 3 each return one NULL. They share a key, but each request
has its own result. Request 2 returns 2. Replacing `INTERSECT` with `EXCEPT`
returns only request 4, with value 3. With `EXCEPT ALL`, requests 1 and 3
also return one NULL each because the right side removes only one of the
two copies.

A bounded correlated recursive CTE runs a separate sequence of working
tables for each binding. A binding with an empty seed never enters the recursive
term. A binding whose working table becomes empty also stops, even if another
binding keeps iterating and the recursive term contains an aggregate that can
produce a row on empty input. The example returns `0, 1` for row `1`, `0, 1, 2, 3`
for row `2`, and no rows for row `3`. With `UNION`, duplicate elimination also
applies within each binding. A literal ordered slice in the recursive term applies
to that binding's rows in the current iteration.

```sql
SET datafusion.optimizer.enable_top_down_decorrelation = true;

SELECT o.id, s.n
FROM (VALUES (1, 1), (2, 3), (3, -1)) AS o(id, depth)
CROSS JOIN LATERAL (
  WITH RECURSIVE walk(n) AS (
    SELECT 0 WHERE o.depth >= 0
    UNION ALL
    SELECT COALESCE(MAX(n) + 1, 0)
    FROM walk
    HAVING MAX(n) IS NULL OR MAX(n) < o.depth
  )
  SELECT n FROM walk
) AS s
ORDER BY o.id, s.n;

RESET datafusion.optimizer.enable_top_down_decorrelation;
```

In the SQL that `plan_to_sql` reconstructs from the original plan,
`o.depth >= 0` stays in the first `SELECT`, called the anchor. The second
`SELECT` reads the previous iteration's rows from the working table `walk`.
Request 3 has no anchor row, so its aggregate never runs.

The default and PostgreSQL unparsers support `WITH RECURSIVE` with one
working table reference in the recursive term. Other dialects must opt in.
In DataFusion, keep `datafusion.execution.enable_recursive_ctes` enabled and
use a stopping condition. Use the PostgreSQL parser for `AS MATERIALIZED`.
In the optimized plan, a `CASE` expression supplies the aggregate result for
a missing group. The unparser keeps that expression inside the recursive
term, so a request with no anchor row still produces no rows.

### Non-correlated subqueries

In a **non-correlated** subquery, the inner query _doesn't_ depend on the outer
query. An independent scalar subquery can share its result across outer rows.

### Scalar subqueries

A **scalar** subquery has one output column. It returns `NULL` for zero
rows and the value for one row. More than one row raises an error when
the subquery runs.

An ungrouped `COUNT(*)` returns one row even on empty input. With
`GROUP BY i.k` there is no group for a missing key. Here the row for
key `2` has `n = 0` and `grouped_n = NULL`.

```sql
SET datafusion.optimizer.enable_top_down_decorrelation = true;

SELECT o.k,
       (SELECT count(*) FROM (VALUES (1)) AS i(k) WHERE i.k = o.k) AS n,
       (SELECT count(*) FROM (VALUES (1)) AS i(k) WHERE i.k = o.k GROUP BY i.k) AS grouped_n
FROM (VALUES (1), (2)) AS o(k)
ORDER BY o.k;

RESET datafusion.optimizer.enable_top_down_decorrelation;
```

A correlated scalar subquery must return at most one row **for each outer
row**. Suppose both tables use `BIGINT` identifiers and `items.id` is unique.
Then `WHERE items.id = o.id + 1` looks up at most one item because `o.id + 1`
has one value throughout that lookup. For a composite key, the filter must
fix every part of the key to establish the same bound.

An expression that reads the inner row can match several unique keys.
If `items.id` contains 1, 2 and 3, all three rows pass the following filter
because `id % 5` equals `id` for each of them.

```sql
SELECT (SELECT id FROM items WHERE id = id % o.x)
FROM (VALUES (5)) AS o(x);
```

With top-down decorrelation disabled, DataFusion rejects this query during
planning. With the option enabled, the second match raises a cardinality
error at execution. If the subquery uses `ORDER BY`, `OFFSET` or `LIMIT`,
DataFusion checks the rows that remain after those operations.

With top-down decorrelation enabled, a scalar subquery in a `CASE` arm in a
projection runs when an input row selects that arm. In this example both
rows return `7`. If a row selects the `THEN` arm, the subquery raises a
cardinality error because it returns two rows.

```sql
SET datafusion.optimizer.enable_top_down_decorrelation = true;

SELECT CASE WHEN o.active THEN (SELECT i.n FROM (VALUES (1), (2)) AS i(n))
            ELSE 7
       END AS result
FROM (VALUES (false), (NULL)) AS o(active);

RESET datafusion.optimizer.enable_top_down_decorrelation;
```

For a repeatable subquery, DataFusion can reuse a result for another row
with the same binding. [Saving input rows](top-down-decorrelation.md#how-long-the-saved-rows-last)
lets different bindings read the same data even when their results differ.

When `plan_to_sql` reconstructs a scalar subquery from an optimized
projection or filter, it keeps the subquery in the branch that needs its
value. Here the first request returns `7` without casting `'bad'`. The
second gets `NULL` because no row matches. The third gets `42`. Changing
the first flag to `true` raises a cast error.

```sql
SET datafusion.optimizer.enable_top_down_decorrelation = true;

SELECT o.id, CASE WHEN o.active THEN (
  SELECT CAST(i.v AS BIGINT)
  FROM (VALUES (1, 'bad'), (3, '42')) AS i(id, v)
  WHERE i.id = o.id
) ELSE 7 END AS result
FROM (VALUES (1, false), (2, true), (3, true)) AS o(id, active)
ORDER BY o.id;

RESET datafusion.optimizer.enable_top_down_decorrelation;
```

With top-down decorrelation enabled,
`SELECT (SELECT random()) AS a, (SELECT random()) AS b` draws two
independent samples. A logical plan can instead use the same scalar
occurrence twice. The unparser rejects that plan because copying the SQL
would draw a second sample. It also rejects a per-row scalar with no outer
reference when SQL could share one result across rows.

Filter pushdown can move a calculation such as `CAST(token AS BIGINT)` into
a conditional scalar's arguments. Evaluating that cast before `CASE` could
fail on a row that should skip the subquery. Moving it into the subquery
could hide the error when the inner table is empty. The unparser rejects
such plans when it cannot preserve the calculation's evaluation.

### Non-scalar subqueries

A **non-scalar** subquery can return any number of rows. The surrounding
operator determines how many columns it accepts and how it handles an
empty result. For example, `EXISTS` returns false and `NOT IN` returns true
when the subquery returns no rows.
