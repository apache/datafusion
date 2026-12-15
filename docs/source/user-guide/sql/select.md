<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements
-->

# SELECT syntax

Queries in DataFusion scan data from tables, subqueries, table functions, or
literal values and return zero or more rows. DataFusion supports the following
general form for `SELECT` queries. Optional clauses can be omitted. The linked
sections describe each clause in more detail.

<pre><code>[ <a href="#with-clause">WITH</a> cte [, ...] ]
<a href="#select-clause">SELECT</a> select_item [, ...]
[ <a href="#select-into">INTO</a> table_name ]
[ <a href="#from-clause">FROM</a> from_item [, ...] ]
[ <a href="#join-clause">JOIN</a> join_item ... ]
[ <a href="#where-clause">WHERE</a> condition ]
[ <a href="#group-by-clause">GROUP BY</a> grouping_element [, ...] | GROUP BY ALL ]
[ <a href="#having-clause">HAVING</a> condition ]
[ <a href="#window-clause">WINDOW</a> window_name AS (window_definition) [, ...] ]
[ <a href="#qualify-clause">QUALIFY</a> condition ]
[ { <a href="#set-operations">UNION</a> | <a href="#set-operations">INTERSECT</a> | <a href="#set-operations">EXCEPT</a> } query ] [...]
[ <a href="#order-by-clause">ORDER BY</a> order_expression [, ...] ]
[ <a href="#limit-and-offset-clauses">LIMIT</a> count ] [ <a href="#limit-and-offset-clauses">OFFSET</a> count ]
[ <a href="#pipe-operators">|&gt;</a> pipe_operator ... ]</code></pre>

Unquoted identifiers are normalized to lower case in SQL queries, but inferred
schema field names are not changed. If a field name contains capital letters or
other characters that require quoting, reference it with double quotes. See this
[example](https://datafusion.apache.org/user-guide/example-usage.html) for
clarification.

## WITH clause

```text
WITH [RECURSIVE] cte_name [(column_name [, ...])] AS (query) [, ...]
```

A `WITH` clause defines common table expressions (CTEs) that can be referenced
by name in the rest of the query.

Examples:

```sql
WITH x AS (SELECT a, MAX(b) AS b FROM t GROUP BY a)
SELECT a, b FROM x;
```

CTEs can also rename their output columns:

```sql
WITH x(key, total) AS (
  SELECT a, SUM(b) FROM t GROUP BY a
)
SELECT key, total FROM x;
```

DataFusion supports `WITH RECURSIVE` for recursive CTEs. Recursive CTE support
is controlled by the `datafusion.execution.enable_recursive_ctes` configuration
setting, which is enabled by default.

```sql
WITH RECURSIVE numbers AS (
  SELECT 1 AS n
  UNION ALL
  SELECT n + 1 FROM numbers WHERE n < 3
)
SELECT n FROM numbers;
```

## SELECT clause

```text
SELECT [ALL | DISTINCT | DISTINCT ON (expression [, ...])]
       select_item [, ...]
       [INTO table_name]
```

The `SELECT` list can contain column references, arbitrary expressions, scalar
functions, aggregate functions, window functions, scalar subqueries, and
wildcards.

Examples:

```sql
SELECT a, b, a + b AS sum_ab FROM table_name;
```

Aliases can be written with or without `AS`:

```sql
SELECT a AS key, b value FROM table_name;
```

`SELECT` can be used without a `FROM` clause when the selected expressions do
not need input rows:

```sql
SELECT 1 + 2 AS three;
```

`SELECT *` requires a `FROM` clause.

### DISTINCT

```text
SELECT DISTINCT select_item [, ...]
SELECT DISTINCT ON (expression [, ...]) select_item [, ...]
```

By default, `SELECT` uses `ALL` semantics and returns every row. The `DISTINCT`
quantifier removes duplicate rows from the query result.

Examples:

```sql
SELECT DISTINCT person, age FROM employees;
```

DataFusion also supports PostgreSQL-style `DISTINCT ON`, which keeps one row for
each distinct value of the listed expressions. Use `ORDER BY` to choose which
row is kept for each group. When `ORDER BY` is present, the initial `ORDER BY`
expressions must match the `DISTINCT ON` expressions.

If multiple rows have the same `DISTINCT ON` values and the `ORDER BY` clause
does not fully order those rows, the row that is kept is not specified. Add
additional `ORDER BY` expressions to make the choice deterministic.

```sql
SELECT DISTINCT ON (customer_id) customer_id, order_id, order_date
FROM orders
ORDER BY customer_id, order_date DESC;
```

### Wildcards

```text
*
table_alias.*
* EXCLUDE column_name
* EXCLUDE (column_name [, ...])
* EXCEPT column_name
* EXCEPT (column_name [, ...])
* REPLACE (expression AS column_name [, ...])
```

Use `*` to select all columns, or `table_alias.*` to select all columns from a
specific input.

Examples:

```sql
SELECT * FROM orders;
SELECT o.* FROM orders AS o;
```

Wildcard projections support `EXCLUDE` and `EXCEPT` to omit columns. Both
accept either a single column name or a parenthesized list of column names.

```sql
SELECT * EXCLUDE customer_id FROM orders;
SELECT * EXCLUDE (customer_id, internal_note) FROM orders;
SELECT * EXCEPT customer_id FROM orders;
SELECT * EXCEPT (customer_id, internal_note) FROM orders;
SELECT o.* EXCLUDE (internal_note) FROM orders AS o;
```

Every name in an `EXCLUDE` or `EXCEPT` list must refer to an existing column.
The list must not name the same column more than once, and the wildcard must
not expand to zero columns.

Wildcard projections also support `REPLACE`, which keeps the original column
name but substitutes a new expression for that column.

```sql
SELECT * REPLACE (price * 2 AS price) FROM products;
SELECT p.* REPLACE (price * 2 AS price, product_id + 1000 AS product_id)
FROM products AS p;
```

`RENAME` and wildcard aliases such as `* AS alias` are not supported.

### SELECT INTO

```text
SELECT select_item [, ...] INTO table_name FROM ...
```

`SELECT ... INTO table_name` creates an in-memory table from the query result.
It is similar to [`CREATE TABLE ... AS SELECT`](ddl.md#create-table).

```sql
SELECT customer_id, SUM(amount) AS total
INTO customer_totals
FROM orders
GROUP BY customer_id;
```

## FROM clause

```text
FROM from_item [, ...]

from_item:
  table_name [[AS] alias [(column_alias [, ...])]]
| (query) [[AS] alias [(column_alias [, ...])]]
| VALUES (expression [, ...]) [, ...] [[AS] alias [(column_alias [, ...])]]
| table_function(argument [, ...]) [[AS] alias [(column_alias [, ...])]]
| UNNEST(expression) [[AS] alias [(column_alias [, ...])]]
```

The `FROM` clause specifies the input relations for the query. Supported inputs
include tables, CTEs, derived tables, `VALUES`, table functions, and `UNNEST`.

Examples:

```sql
SELECT t.a FROM table_name AS t;
```

Table aliases can include column aliases:

```sql
SELECT x, y
FROM some_table AS t(x, y);
```

Subqueries can be used in the `FROM` clause:

```sql
SELECT q.a
FROM (SELECT a FROM table_name WHERE a > 10) AS q;
```

`VALUES` can be used as a table expression:

```sql
SELECT *
FROM VALUES (1, 'a'), (2, 'b') AS t(id, label);
```

Table functions such as `range` and `generate_series` can be used in `FROM`:

```sql
SELECT value FROM range(0, 3);
```

`UNNEST` expands a list, array, or similar nested value into one row for each
element. It can be used in the `SELECT` list to expand a value in each input
row, or as an input relation in `FROM`. When used in `FROM`, it can be given a
table alias and column alias.

```sql
SELECT * FROM UNNEST([1, 2, 3]) AS u(value);
```

To expand a column for each input row, use `UNNEST` in the `SELECT` list:

```sql
SELECT id, UNNEST(items) FROM orders;
```

`UNNEST` in the `FROM` clause cannot yet reference columns from preceding `FROM`
items (implicit lateral references such as `FROM orders AS t, UNNEST(t.items)`
are not currently supported).

### `unnest_outer`

`unnest_outer(col)` is the outer-unnest peer to `UNNEST(col)`. The two differ
only in how `NULL` and empty input lists are handled:

| Form                | `NULL` input list | Empty input list |
| ------------------- | ----------------- | ---------------- |
| `UNNEST(col)`       | dropped           | dropped          |
| `unnest_outer(col)` | one `NULL` row    | one `NULL` row   |

```sql
SELECT id, unnest_outer(tags) AS tag FROM rows;
```

An input row with an empty `tags` array or `NULL` `tags` produces one output
row whose `tag` is `NULL`, instead of being dropped. This is analogous to the
outer variant offered by other engines (Spark `explode_outer`, Hive `EXPLODE OUTER`, Snowflake `FLATTEN(OUTER => true)`).

`unnest_outer` cannot be mixed with `unnest` in the same `SELECT` — the
unnest plan node carries a single null-handling mode for all its output
columns, so a mix would be ambiguous. The planner returns an error in that
case.

## WHERE clause

```text
WHERE condition
```

The `WHERE` clause filters input rows before grouping, aggregation, and window
processing.

```sql
SELECT a FROM table_name WHERE a > 10;
```

## JOIN clause

```text
from_item [join_type] JOIN from_item [join_condition]
from_item ASOF JOIN from_item MATCH_CONDITION (condition) [join_condition]
from_item CROSS JOIN from_item
from_item NATURAL JOIN from_item
from_item [join_type] JOIN LATERAL (query) AS alias [join_condition]
from_item, LATERAL (query) AS alias

join_type:
  INNER
| LEFT [OUTER]
| RIGHT [OUTER]
| FULL [OUTER]
| LEFT SEMI
| RIGHT SEMI
| LEFT ANTI
| RIGHT ANTI

join_condition:
  ON condition
| USING (column_name [, ...])
```

Joins are written inside the `FROM` clause between input relations.

Join conditions can use `ON` or `USING`.

Examples:

```sql
SELECT *
FROM orders AS o
JOIN customers AS c ON o.customer_id = c.id;

SELECT *
FROM orders
JOIN customers USING (customer_id);
```

The join examples below use this table:

```sql
select * from x;
+----------+----------+
| column_1 | column_2 |
+----------+----------+
| 1        | 2        |
+----------+----------+
```

### INNER JOIN

The keywords `JOIN` or `INNER JOIN` define a join that only shows rows where there is a match in both tables.

```sql
SELECT * FROM x INNER JOIN x AS y ON x.column_1 = y.column_1;
+----------+----------+----------+----------+
| column_1 | column_2 | column_1 | column_2 |
+----------+----------+----------+----------+
| 1        | 2        | 1        | 2        |
+----------+----------+----------+----------+
```

The same behavior can also be written by listing both inputs in the `FROM`
clause and putting the join condition in the `WHERE` clause:

```sql
SELECT * FROM x, x AS y WHERE x.column_1 = y.column_1;
```

### LEFT OUTER JOIN

The keywords `LEFT JOIN` or `LEFT OUTER JOIN` define a join that includes all rows from the left table even if there
is not a match in the right table. When there is no match, null values are produced for the right side of the join.

```sql
SELECT * FROM x LEFT JOIN x AS y ON x.column_1 = y.column_2;
+----------+----------+----------+----------+
| column_1 | column_2 | column_1 | column_2 |
+----------+----------+----------+----------+
| 1        | 2        |          |          |
+----------+----------+----------+----------+
```

### ASOF JOIN

DataFusion follows the
[Snowflake `ASOF JOIN` syntax](https://docs.snowflake.com/en/sql-reference/constructs/asof-join).
An `ASOF JOIN` matches each left row with at most one right row according to an
ordered comparison. It preserves every left row and fills the right columns
with `NULL` when no right row matches.

```sql
SELECT t.*, p.price
FROM trades AS t
ASOF JOIN prices AS p
MATCH_CONDITION (t.ts >= p.ts)
ON t.symbol = p.symbol;
```

`MATCH_CONDITION` must compare an expression from the left input with an
expression from the right input using one of the following operators. Operand
order is significant: the left input expression must appear on the left.

| Condition | Selected right row                        |
| --------- | ----------------------------------------- |
| `l >= r`  | Greatest `r` less than or equal to `l`    |
| `l > r`   | Greatest `r` strictly less than `l`       |
| `l <= r`  | Smallest `r` greater than or equal to `l` |
| `l < r`   | Smallest `r` strictly greater than `l`    |

An optional `ON` clause containing equality conditions combined with `AND`, or
a `USING` clause, divides rows into equality groups before the ordered match.
An unqualified `USING` key appears once in wildcard output, while both qualified
input keys remain addressable.

Without equality keys, all rows belong to one group. The first left partition
to produce a row starts the right input. If the left input is empty, the join
never starts the right input. Planning can still list files, read metadata
and report errors before execution.

The join collects one ordered right partition in memory. Each left partition
can scan those shared batches independently, so output partitioning follows
the left input. The complete right input must fit in memory. ASOF execution
does not yet support spilling or repartitioning the join.

A `NULL` in either ordered expression or in any equality key does not match.
Both inputs must be bounded. If multiple right rows have the same equality keys
and ordered value, which tied row is selected is nondeterministic.
For example, if two prices for the same symbol have the latest eligible
timestamp, either price can appear in the result.

### ASOF JOIN LATERAL

With the experimental `datafusion.optimizer.enable_top_down_decorrelation`
option enabled, a bounded lateral query can filter observations using the
current left row. The filter applies **before** the nearest match is chosen.

```sql
SET datafusion.optimizer.enable_top_down_decorrelation = true;

SELECT l.id, r.ts
FROM (VALUES (1, 10, 2), (2, 10, 4), (3, 10, NULL)) AS l(id, ts, upper_v)
ASOF JOIN LATERAL (
  SELECT i.ts FROM (VALUES (7, 1), (9, 3)) AS i(ts, v)
  WHERE i.v < l.upper_v
) AS r MATCH_CONDITION (l.ts >= r.ts)
ORDER BY l.id;

RESET datafusion.optimizer.enable_top_down_decorrelation;
```

The first request rejects the value `3` at time `9` and matches time `7`.
Filtering the result of an ordinary ASOF join would lose that match.
The second request accepts time `9`. The third has a `NULL` limit, so it
keeps its left row with `NULL` in `r.ts`.

For this query, `EXPLAIN` shows a `bound` on `AsOf Join` and `AsOfJoinExec`.
The time comparison orders the search. The bound tests eligibility without
copying observations for each distinct limit. An `ON` or `USING` clause
still restricts the search to matching keys. Each left partition keeps
a list of candidates that can grow to the size of the largest key group.

The direct search supports several upper limits or several lower limits on
the same reading. For example, suppose the request has an inclusive cap
and an exclusive cutoff.

```sql
SELECT l.id, r.ts FROM (VALUES
  (1, 10, 3, 3), (2, 10, 3, 4), (3, 10, NULL, 4), (4, 10, 4, NULL)
) l(id, ts, cap, cutoff)
ASOF JOIN LATERAL (
  SELECT i.ts, i.v FROM (VALUES (7, 1), (9, 3)) i(ts, v)
  WHERE i.v <= l.cap AND l.cutoff > i.v
) r MATCH_CONDITION (l.ts >= r.ts)
ORDER BY l.id;
```

The first request needs `v < 3` because the limits tie and the cutoff
excludes `3`. It gets time `7`. The second needs `v <= 3` and gets time
`9`. The last two keep their left rows with no match. A `NULL` in **any**
limit or in the reading prevents a match. For lower limits, the largest
limit wins and a strict comparison still wins a tie.

A request can also set both ends of an interval on the same reading.

```sql
SELECT l.id, r.ts FROM (VALUES
  (1, 10, NULL, 5), (2, 11, 3, 5), (3, 12, 3, 5), (4, 13, 1, 3)
) l(id, ts, lo, hi)
ASOF JOIN LATERAL (
  SELECT i.ts, i.v FROM (VALUES (7, 1), (8, 3), (9, 2)) i(ts, v)
  WHERE l.lo <= i.v AND i.v < l.hi
) r MATCH_CONDITION (l.ts >= r.ts)
ORDER BY l.id;
```

The first request has no match. The next two require `[3, 5)`, so the
reading at time `8` wins. The last request changes the interval to
`[1, 3)` and gets the reading at time `9`.

Within each key group, a partition keeps one winner while the interval
stays the same. Changing an endpoint or its strictness can admit a row
the previous interval rejected. The partition can revisit all readings
that satisfy the time condition, even after the right scan ends.

The join still buffers the entire right input. Only the time cursor
evaluates equality keys as it reaches each batch. When the estimated
savings from avoiding repeated scans exceed the cost of sorting the
eligible rows, the partition indexes those rows. Building the index
takes temporary space to sort the positions of non-NULL readings. The
index keeps one entry per distinct value until the key changes.

A newly eligible reading can win immediately. When the interval changes,
the join searches the index and scans the newer readings. It adds those
readings to the index only when the estimated savings from repeated
scans exceed the cost of inserting them.

A rename can expose the same reading at two levels of a subquery.
Here the inner query applies the cap and the outer query applies the
cutoff. Both compare twice the original value.

```sql
SELECT l.id, r.ts FROM (VALUES
  (1, 10, 6, 6), (2, 10, 6, 7), (3, 10, 6, NULL)
) l(id, ts, cap, cutoff)
ASOF JOIN LATERAL (
  SELECT s.t AS ts, s.raw_v * 2 AS reading FROM (
    SELECT i.v AS raw_v, i.ts AS t FROM (VALUES (7, 1), (9, 3), (10, -1)) i(ts, v)
    WHERE i.v * 2 <= l.cap AND i.v * 2 > 0
  ) s WHERE l.cutoff > s.raw_v * 2
) r MATCH_CONDITION (l.ts >= r.ts)
ORDER BY l.id;
```

The local filter `i.v * 2 > 0` removes time `10` before matching.
The planner follows `raw_v` back to `i.v`, so both limits use one
computed reading. The requests match times `7`, `9` and `NULL`.
Renaming a different column to `raw_v` would give the second comparison
a different input, even if the types were identical.

Every bound uses `<`, `<=`, `>` or `>=`. The reading and all its limits
must have the same Arrow type, including its parameters. You can use
the following types.

- Signed and unsigned integers, `Date32` and `Date64`.
- `Timestamp` and `Duration` in seconds, milliseconds, microseconds or
  nanoseconds. Timestamps must also have identical time zone metadata.
- `Time32` in seconds or milliseconds and `Time64` in microseconds or
  nanoseconds.
- `Decimal32`, `Decimal64` and `Decimal128` with matching precision and scale.
  The search compares the stored coefficients without rounding.
- `Utf8`, `LargeUtf8` and `Utf8View` in UTF-8 byte order.
- `Binary`, `LargeBinary`, `BinaryView` and `FixedSizeBinary` in lexicographic
  byte order. Fixed-size columns must have the same width.
- `Boolean`, with `false` before `true`.

For example, if the observations at times `7` and `9` have tags `'a'` and
`'c'`, a request with `WHERE i.tag < l.tag` and limit `'b'` matches time `7`.
Each candidate stores the batch and row where the tag appears. The memory
pool accounts for the shared right buffers once and for each partition's
candidate list separately.

`MATCH_CONDITION (l.ts >= r.ts)` can order readings by
timestamp while `WHERE i.price < l.budget` tests a decimal price. The
timestamp comparison says nothing about the two price columns. If their
scales differ, the direct search cannot use them as a bound.

The same rule applies to encodings. A Parquet scan can produce `Utf8View`
even if the original table used `Utf8`. Use `arrow_typeof` to check both
columns. The direct search also excludes floating-point bounds, which
need special handling for signed zero and NaN.

Each side can compute its own comparison value. For example, suppose
`i.v` is an `Int32` reading and `l.upper_v` is an `Int64` limit.

```sql
SELECT l.id, r.ts
FROM requests l
ASOF JOIN LATERAL (
  SELECT i.ts FROM readings i
  WHERE i.verified
    AND CAST(i.v AS BIGINT) < CASE WHEN l.active THEN l.upper_v END
) r MATCH_CONDITION (l.ts >= r.ts);
```

The direct plan filters out unverified readings, widens the remaining
values on the right and computes the limit on the left. If `l.active`
is false or `NULL`, the limit is `NULL` and the request survives with
no match. The predicate `CAST(i.v AS BIGINT) < l.upper_v AND l.active`
has the same effect. Moving `l.active` to a filter on the join result
would remove the request.

A condition on the request alone, such as `WHERE l.hi - l.lo > 0`,
can also prevent a match without a limit on a reading. A false or
`NULL` condition leaves all right columns `NULL`. The planner can
guard the left time with `CASE`, which may require sorting the left
input again. When a captured equality supplies a key, the planner can
test that key instead and preserve the input ordering.

The planner can move an expression only when it gives repeatable results
and cannot fail on any additional row. This includes integer widening
that preserves the full input range, `CASE` with safe conditions and
branches, and `+`, `-` and `*` on two `Int64` operands. Those integer
operations wrap on overflow. An expression such as
`CAST(i.text_value AS BIGINT)` can fail on a reading that no request
would use. The direct search excludes such casts, division and
`abs` on signed integers.

You can replace either or both `VALUES` inputs above with in-memory tables
or file tables. The direct search can read each table once, including
through aliases, safe projections and safe filters. A scan may read
multiple files and partitions. The physical plan for each ASOF input
must report `Boundedness::Bounded`. This includes finite streams.

The complete right input must fit in memory, including readings later
than every request in a backward search. For a two-sided interval,
the join can build an index over eligible readings that it would
otherwise scan repeatedly. The index and temporary sort positions
use additional memory. A small index can still accompany a large
right input.

Bounds on different readings or a right-side `LIMIT` can require the
[correlated subquery](subqueries.md#correlated-subqueries) rewrite to
evaluate the right input for distinct tuples of captured values. This
rewrite can [share a single file scan](top-down-decorrelation.md#reading-a-file-once-for-several-outer-rows)
across requests. The planner rejects a correlated filter containing a
volatile expression such as `random()`.

### RIGHT OUTER JOIN

The keywords `RIGHT JOIN` or `RIGHT OUTER JOIN` define a join that includes all rows from the right table even if there
is not a match in the left table. When there is no match, null values are produced for the left side of the join.

```sql
SELECT * FROM x RIGHT JOIN x AS y ON x.column_1 = y.column_2;
+----------+----------+----------+----------+
| column_1 | column_2 | column_1 | column_2 |
+----------+----------+----------+----------+
|          |          | 1        | 2        |
+----------+----------+----------+----------+
```

### FULL OUTER JOIN

The keywords `FULL JOIN` or `FULL OUTER JOIN` define a join that is effectively a union of a `LEFT OUTER JOIN` and
`RIGHT OUTER JOIN`. It will show all rows from the left and right side of the join and will produce null values on
either side of the join where there is not a match.

```sql
SELECT * FROM x FULL OUTER JOIN x AS y ON x.column_1 = y.column_2;
+----------+----------+----------+----------+
| column_1 | column_2 | column_1 | column_2 |
+----------+----------+----------+----------+
| 1        | 2        |          |          |
|          |          | 1        | 2        |
+----------+----------+----------+----------+
```

### NATURAL JOIN

A `NATURAL JOIN` defines an inner join based on common column names found between the input tables. When no common
column names are found, it behaves like a `CROSS JOIN`.

```sql
SELECT * FROM x NATURAL JOIN x AS y;
+----------+----------+
| column_1 | column_2 |
+----------+----------+
| 1        | 2        |
+----------+----------+
```

### CROSS JOIN

A `CROSS JOIN` produces a cartesian product that matches every row in the left side of the join with every row in the
right side of the join.

```sql
SELECT * FROM x CROSS JOIN x AS y;
+----------+----------+----------+----------+
| column_1 | column_2 | column_1 | column_2 |
+----------+----------+----------+----------+
| 1        | 2        | 1        | 2        |
+----------+----------+----------+----------+
```

### LEFT SEMI JOIN

The `LEFT SEMI JOIN` returns all rows from the left table that have at least one matching row in the right table, and
projects only the columns from the left table.

```sql
SELECT * FROM x LEFT SEMI JOIN x AS y ON x.column_1 = y.column_1;
+----------+----------+
| column_1 | column_2 |
+----------+----------+
| 1        | 2        |
+----------+----------+
```

### RIGHT SEMI JOIN

The `RIGHT SEMI JOIN` returns all rows from the right table that have at least one matching row in the left table, and
only projects the columns from the right table.

```sql
SELECT * FROM x RIGHT SEMI JOIN x AS y ON x.column_1 = y.column_1;
+----------+----------+
| column_1 | column_2 |
+----------+----------+
| 1        | 2        |
+----------+----------+
```

### LEFT ANTI JOIN

The `LEFT ANTI JOIN` returns all rows from the left table that do not have any matching row in the right table, projecting
only the left table's columns.

```sql
SELECT * FROM x LEFT ANTI JOIN x AS y ON x.column_1 = y.column_1;
+----------+----------+
| column_1 | column_2 |
+----------+----------+
+----------+----------+
```

### RIGHT ANTI JOIN

The `RIGHT ANTI JOIN` returns all rows from the right table that do not have any matching row in the left table, projecting
only the right table's columns.

```sql
SELECT * FROM x RIGHT ANTI JOIN x AS y ON x.column_1 = y.column_1;
+----------+----------+
| column_1 | column_2 |
+----------+----------+
+----------+----------+
```

### LATERAL JOIN

A `LATERAL JOIN` allows the right-hand side of a join to reference columns from
the left-hand side. Conceptually, the subquery on the right is evaluated once
for each row of the left-hand table, which makes it possible to "parameterize" a
subquery with values from preceding tables.

Use the `LATERAL` keyword when a `FROM` clause subquery refers to columns
from the left side.

The following examples use these tables:

```sql
CREATE TABLE departments(id INT, name TEXT) AS VALUES (1, 'HR'), (2, 'Eng'), (3, 'Sales');
CREATE TABLE employees(id INT, dept_id INT, name TEXT) AS VALUES
  (10, 1, 'Alice'), (20, 1, 'Bob'), (30, 2, 'Carol');
```

#### Comma syntax

The most concise form places `LATERAL` after a comma in the `FROM` clause.
Rows from the left table that have no matching rows in the subquery are excluded
(inner join semantics).

```sql
SELECT d.name AS dept, e.name AS emp
FROM departments d, LATERAL (
    SELECT employees.name FROM employees WHERE employees.dept_id = d.id
) AS e
ORDER BY dept, emp;
+------+-------+
| dept | emp   |
+------+-------+
| Eng  | Carol |
| HR   | Alice |
| HR   | Bob   |
+------+-------+
```

#### CROSS JOIN LATERAL

Equivalent to the comma syntax above.

```sql
SELECT d.name AS dept, e.name AS emp
FROM departments d
CROSS JOIN LATERAL (
    SELECT employees.name FROM employees WHERE employees.dept_id = d.id
) AS e
ORDER BY dept, emp;
+------+-------+
| dept | emp   |
+------+-------+
| Eng  | Carol |
| HR   | Alice |
| HR   | Bob   |
+------+-------+
```

#### JOIN LATERAL ... ON

`JOIN LATERAL` with an `ON` clause applies the `ON` condition as an additional
filter after the lateral subquery is evaluated.

```sql
SELECT d.name AS dept, sub.emp, sub.cnt
FROM departments d
JOIN LATERAL (
    SELECT count(*) AS cnt, min(employees.name) AS emp
    FROM employees WHERE employees.dept_id = d.id
) AS sub ON sub.cnt > 0
ORDER BY dept;
+------+-------+-----+
| dept | emp   | cnt |
+------+-------+-----+
| Eng  | Carol | 1   |
| HR   | Alice | 2   |
+------+-------+-----+
```

#### LEFT JOIN LATERAL

`LEFT JOIN LATERAL` preserves all rows from the left table. When the lateral
subquery produces no matching rows, the right-side columns are filled with
NULLs.

```sql
SELECT d.name AS dept, e.name AS emp
FROM departments d
LEFT JOIN LATERAL (
    SELECT employees.name FROM employees WHERE employees.dept_id = d.id
) AS e ON true
ORDER BY dept, emp;
+-------+-------+
| dept  | emp   |
+-------+-------+
| Eng   | Carol |
| HR    | Alice |
| HR    | Bob   |
| Sales | NULL  |
+-------+-------+
```

The `ON` clause can also filter results. Rows that do not satisfy the `ON`
condition are preserved with NULLs, just like a regular `LEFT JOIN`:

```sql
SELECT d.name AS dept, sub.cnt
FROM departments d
LEFT JOIN LATERAL (
    SELECT count(*) AS cnt
    FROM employees WHERE employees.dept_id = d.id
) AS sub ON sub.cnt > 0
ORDER BY dept;
+-------+------+
| dept  | cnt  |
+-------+------+
| Eng   | 1    |
| HR    | 2    |
| Sales | NULL |
+-------+------+
```

#### Row-dependent table functions

With top-down decorrelation enabled, the built-in `generate_series` and
`range` table functions can take arguments from the current left row.
`generate_series` includes its endpoint when the step reaches it, while
`range` excludes it. Both accept ascending and descending integer or
temporal series. They emit bounded batches as the caller reads them.

```sql
SET datafusion.optimizer.enable_top_down_decorrelation = true;

SELECT o.id, s.value, s.ordinal
FROM (VALUES (1, 0, 4, 2), (2, 4, 0, -2), (3, NULL, 4, 2))
  AS o(id, start_value, stop_value, stride)
LEFT JOIN LATERAL
  generate_series(o.start_value, o.stop_value, o.stride)
  WITH ORDINALITY AS s(value, ordinal) ON TRUE
ORDER BY o.id, s.ordinal;

RESET datafusion.optimizer.enable_top_down_decorrelation;
```

`WITH ORDINALITY` numbers the generated rows from one for each input row,
before applying the `ON` predicate. A `NULL` series argument produces no rows,
so row `3` gets one padded row with `NULL` in both right columns.

Relational `UNNEST` keeps duplicates and `NULL` elements. In the next query,
row `1` contains a list with one `NULL` element. It gets ordinal `1`. The
empty list and the `NULL` list produce no elements, so the left join supplies
a row with a `NULL` ordinal for each. A cross join would omit both rows.

```sql
SET datafusion.optimizer.enable_top_down_decorrelation = true;

SELECT o.id, u.value, u.ordinal
FROM (VALUES (1, ARRAY[NULL::INT]), (2, ARRAY[]::INT[]), (3, NULL::INT[]))
  AS o(id, items)
LEFT JOIN LATERAL UNNEST(o.items) WITH ORDINALITY AS u(value, ordinal) ON TRUE
ORDER BY o.id, u.ordinal;

RESET datafusion.optimizer.enable_top_down_decorrelation;
```

#### Plan transport

Native Protobuf can serialize optimized logical and physical plans for
row-dependent `generate_series`, `range`, and `UNNEST`. The optimized plan
records which input row supplies the function arguments. The physical plan
also records ordinality, the `ON` predicate, `LEFT` padding, and any output
projection or limit on the expansion. A reader needs support for the
table-function expansion node.

The SQL unparser can reconstruct lateral `generate_series`, `range`, and
`UNNEST` calls from the original and optimized plans. The default and PostgreSQL
dialects support this syntax. To run the SQL in DataFusion, enable top-down
decorrelation and register the same functions. Function arguments can reference
the left input. The `ON` predicate can also reference generated values and
ordinals, including when the final projection omits them.

When a `CASE` arm counts rows from `generate_series(0, o.stop, o.stride)`,
the unparser keeps the scalar subquery in that arm. A zero stride raises an
error only when the row selects that arm.

Native serialization rejects unresolved outer bindings in function arguments
and optimized dependent scalars. Substrait cannot represent row-dependent
expansion.

#### Limitations

The following patterns are not yet supported:

- Outer references in the `SELECT` list of the lateral subquery (e.g., `LATERAL (SELECT outer.col + 1)`).
- `HAVING` in lateral subqueries.
- `FULL OUTER JOIN LATERAL`, `RIGHT JOIN LATERAL`, `RIGHT SEMI JOIN LATERAL`, and `RIGHT ANTI JOIN LATERAL`.

## GROUP BY clause

```text
GROUP BY ALL
GROUP BY grouping_element [, ...]

grouping_element:
  expression
  ordinal_position
  ROLLUP(expression [, ...])
  CUBE(expression [, ...])
  GROUPING SETS ((grouping_element [, ...]) [, ...])
```

The `GROUP BY` clause groups rows before aggregate expressions are evaluated.
Grouping elements can be expressions, output aliases, or ordinal positions in
the `SELECT` list.

Examples:

```sql
SELECT a, b, MAX(c) FROM table_name GROUP BY a, b;
SELECT a AS key, COUNT(*) FROM table_name GROUP BY key;
SELECT a, b, COUNT(*) FROM table_name GROUP BY 1, 2;
```

If `customer_id` is the primary key of `customers`, each group below has a
single `name`. DataFusion can return that name without listing it in
`GROUP BY`.

```sql
SELECT customer_id, name FROM customers GROUP BY customer_id;
```

Joining a customer to several orders can repeat the name and the order
amount. The name still depends only on `customer_id`. In this query,
`STDDEV` counts each distinct amount once per customer, even if several
orders have the same amount.

```sql
SELECT c.customer_id, c.name, STDDEV(DISTINCT o.amount) AS spread
FROM customers c JOIN orders o ON c.customer_id = o.customer_id
GROUP BY c.customer_id;
```

If a subquery computes a column, DataFusion can skip the calculation when
no outer query uses it. Naming the computed column in `GROUP BY` or
`ORDER BY` can require evaluating it even when the result omits it.

`GROUP BY ALL` groups by every non-aggregate expression in the `SELECT` list.

```sql
SELECT a, b, SUM(c) FROM table_name GROUP BY ALL;
```

Grouping sets allow a single query to compute aggregates for multiple grouping
levels. `ROLLUP(a, b)` computes aggregate rows grouped by `(a, b)`, then by
`a`, then over all input rows. `CUBE(a, b)` computes aggregate rows for all
combinations of `a` and `b`. `GROUPING SETS` lets you list the grouping levels
explicitly.

```sql
SELECT a, b, SUM(c) FROM table_name GROUP BY ROLLUP(a, b);
SELECT a, b, SUM(c) FROM table_name GROUP BY CUBE(a, b);
SELECT a, b, SUM(c)
FROM table_name
GROUP BY GROUPING SETS ((a), (a, b), ());
```

Some aggregate functions accept an optional ordering requirement, such as
`ARRAY_AGG`. If an ordering requirement is given, aggregation is calculated in
that order.

```sql
SELECT a, b, ARRAY_AGG(c ORDER BY d) FROM table_name GROUP BY a, b;
```

## HAVING clause

```text
HAVING condition
```

The `HAVING` clause filters groups after aggregation. It can reference grouping
expressions, aggregate expressions, and aliases from the `SELECT` list.

```sql
SELECT a, b, MAX(c) AS max_c
FROM table_name
GROUP BY a, b
HAVING max_c > 10;
```

## WINDOW clause

```text
WINDOW window_name AS (window_definition) [, ...]
```

The `WINDOW` clause defines named window specifications that can be referenced
from window functions. See [Window Functions](window_functions.md) for the full
window-function reference.

```sql
SELECT
  depname,
  empno,
  salary,
  AVG(salary) OVER w AS avg_salary
FROM empsalary
WINDOW w AS (PARTITION BY depname ORDER BY salary DESC);
```

## QUALIFY clause

```text
QUALIFY condition
```

The `QUALIFY` clause filters rows after window functions are evaluated. A query
with `QUALIFY` must contain a window function in either the `SELECT` list or the
`QUALIFY` expression. `QUALIFY` can reference aliases from the `SELECT` list.

```sql
SELECT ROW_NUMBER() OVER (PARTITION BY region ORDER BY sales DESC) AS rk
FROM table_name
QUALIFY rk <= 3;
```

## Set operations

```text
query UNION [ALL | DISTINCT] [BY NAME] query
query INTERSECT [ALL | DISTINCT] query
query EXCEPT [ALL | DISTINCT] query
```

Set operations combine the results of two queries into a single result. They
operate on whole rows rather than on individual columns, and the input queries
must produce compatible columns. Except for `UNION ... BY NAME` variants,
inputs must have the same number of output columns.

`UNION` returns rows from both inputs and removes duplicates by default.
`UNION DISTINCT` is equivalent to `UNION`; `UNION ALL` preserves duplicates.

Examples:

```sql
SELECT
    a,
    b,
    c
FROM table1
UNION ALL
SELECT
    a,
    b,
    c
FROM table2
```

`INTERSECT` returns rows that appear in both inputs. `EXCEPT` returns rows from
the left input that do not appear in the right input. Both support `ALL` and
`DISTINCT`.

For each row value, `INTERSECT ALL` returns the smaller of its two input
counts. `EXCEPT ALL` subtracts its right input count from its left input count,
with a minimum of zero. If a row appears twice on the left and once on the
right, each of these operations returns it once. Matching rows can contain
`NULL` in the same positions.

```sql
SELECT a FROM table1
INTERSECT
SELECT a FROM table2;

SELECT a FROM table1
EXCEPT ALL
SELECT a FROM table2;
```

`UNION BY NAME` matches columns by name instead of by position. `UNION ALL BY NAME` preserves duplicates, and `UNION DISTINCT BY NAME` removes duplicates.

```sql
SELECT a, b FROM table1
UNION BY NAME
SELECT b, a FROM table2;
```

Set operations can be followed by `ORDER BY`, `LIMIT`, and `OFFSET` clauses,
which apply to the combined result.

## ORDER BY clause

```text
ORDER BY order_expression [ASC | DESC] [NULLS FIRST | NULLS LAST] [, ...]
```

`ORDER BY` sorts query results. Each `order_expression` can be an expression, a
`SELECT` alias, or an ordinal position. The default direction is ascending
(`ASC`).

If multiple rows have the same values for every `ORDER BY` expression, their
relative order is not specified. Add additional `ORDER BY` expressions to break
ties when the exact row order matters.

Examples:

```sql
SELECT age, person FROM table_name ORDER BY age;
SELECT age, person FROM table_name ORDER BY age DESC;
SELECT age AS years, person FROM table_name ORDER BY years;
SELECT age, person FROM table_name ORDER BY 1, person DESC;
```

Use `NULLS FIRST` or `NULLS LAST` to control where null values sort:

```sql
SELECT age, person FROM table_name ORDER BY age DESC NULLS LAST;
```

With the DuckDB dialect, DataFusion supports `ORDER BY ALL`, which orders by
every column in the `SELECT` list from left to right. All selected items must
be column references; ordering by computed expressions such as `a + b` is not
supported:

```sql
SET datafusion.sql_parser.dialect = 'DuckDB';
SELECT address, zip FROM addresses ORDER BY ALL DESC;
```

## LIMIT and OFFSET clauses

```text
[LIMIT count]
[OFFSET count]
```

`LIMIT` restricts the number of rows returned. `OFFSET` skips rows before
returning results. The count expressions must be constant expressions that
evaluate to non-negative integers or `NULL`; column references are not allowed.
`NULL` has no effect.

Without an `ORDER BY` clause, `LIMIT` and `OFFSET` operate on an unspecified row
order, so the returned rows are not guaranteed to be deterministic.

Examples:

```sql
SELECT age, person FROM table_name LIMIT 10;
SELECT age, person FROM table_name OFFSET 20;
SELECT age, person FROM table_name LIMIT 10 OFFSET 20;
SELECT age, person FROM table_name OFFSET 20 LIMIT 10;
```

DataFusion also accepts MySQL-style `LIMIT offset, count`:

```sql
SELECT age, person FROM table_name LIMIT 20, 10;
```

## Pipe operators

```text
query |> pipe_operator [|> pipe_operator ...]
```

DataFusion supports BigQuery-style pipe operators (`|>`).

DataFusion currently supports the following pipe operators:

- [WHERE](#pipe_where)
- [ORDER BY](#pipe_order_by)
- [LIMIT](#pipe_limit)
- [SELECT](#pipe_select)
- [EXTEND](#pipe_extend)
- [AS](#pipe_as)
- [UNION](#pipe_union)
- [INTERSECT](#pipe_intersect)
- [EXCEPT](#pipe_except)
- [AGGREGATE](#pipe_aggregate)
- [JOIN](#pipe_join)

(pipe_where)=

### WHERE

```sql
select * from range(0,10)
|> where value < 2;
+-------+
| value |
+-------+
| 0     |
| 1     |
+-------+
```

(pipe_order_by)=

### ORDER BY

```sql
select * from range(0,3)
|> order by value desc;
+-------+
| value |
+-------+
| 2     |
| 1     |
| 0     |
+-------+
```

(pipe_limit)=

### LIMIT

```sql
select * from range(0,3)
|> order by value desc
|> limit 1;
+-------+
| value |
+-------+
| 2     |
+-------+
```

(pipe_select)=

### SELECT

```sql
select * from range(0,3)
|> select value + 10;
+---------------------------+
| range().value + Int64(10) |
+---------------------------+
| 10                        |
| 11                        |
| 12                        |
+---------------------------+
```

(pipe_extend)=

### EXTEND

```sql
select * from range(0,3)
|> extend -value AS minus_value;
+-------+-------------+
| value | minus_value |
+-------+-------------+
| 0     | 0           |
| 1     | -1          |
| 2     | -2          |
+-------+-------------+
```

(pipe_as)=

### AS

```sql
select * from range(0,3)
|> as my_range
|> SELECT my_range.value;
+-------+
| value |
+-------+
| 0     |
| 1     |
| 2     |
+-------+
```

(pipe_union)=

### UNION

```sql
select * from range(0,3)
|> union all (
  select * from range(3,6)
);
+-------+
| value |
+-------+
| 0     |
| 1     |
| 2     |
| 3     |
| 4     |
| 5     |
+-------+
```

(pipe_intersect)=

### INTERSECT

```sql
select * from range(0,100)
|> INTERSECT DISTINCT (
  select 3
);
+-------+
| value |
+-------+
| 3     |
+-------+
```

(pipe_except)=

### EXCEPT

```sql
select * from range(0,10)
|> EXCEPT DISTINCT (select * from range(5,10));
+-------+
| value |
+-------+
| 0     |
| 1     |
| 2     |
| 3     |
| 4     |
+-------+
```

(pipe_aggregate)=

### AGGREGATE

```sql
select * from range(0,3)
|> aggregate sum(value) AS total;
+-------+
| total |
+-------+
| 3     |
+-------+
```

(pipe_join)=

### JOIN

```sql
(
  SELECT 'apples' AS item, 2 AS sales
  UNION ALL
  SELECT 'bananas' AS item, 5 AS sales
)
|> AS produce_sales
|> LEFT JOIN
     (
       SELECT 'apples' AS item, 123 AS id
     ) AS produce_data
   ON produce_sales.item = produce_data.item
|> SELECT produce_sales.item, sales, id;
+--------+-------+------+
| item   | sales | id   |
+--------+-------+------+
| apples | 2     | 123  |
| bananas| 5     | NULL |
+--------+-------+------+
```
