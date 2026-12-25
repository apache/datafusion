-- The subquery table `r`, shared by every query and both layouts of `l`.
--
-- Each `b_*` column is one match regime for `l.a OP r.b_*`. It is fixed by the
-- column's min or max alone, because for a single inequality that is all that
-- decides whether an `l` row has a match:
--   b_sel   max just under 1% of RE_L_ROWS  `a < b_sel` matches the lowest 1% of l
--   b_half  max just under RE_L_ROWS / 2    `a < b_half` matches about half of l
--   b_all   min at RE_L_ROWS                `a < b_all` matches every non-NULL a
--   b_none  max at -1                       `a < b_none` matches nothing
--   b_top   min just above 99% of RE_L_ROWS `a > b_top` matches the top 1% of l
--   b_one   the single value 5              `a <> b_one` matches all but a = 5
--   b_rise  RE_L_ROWS + the row number      `a < b_rise` matches every non-NULL a,
--                                           and rises with the row order
-- Every 97th row is NULL in every `b_*` column, which keeps NULLs on the
-- subquery side without moving any min or max. `c` is the row number, used by
-- the queries that filter `r` before the comparison.
--
-- `h` scrambles the row number over 0..RE_L_ROWS with the same multiplier as
-- load/scrambled.sql, so the values are spread over the whole key range and
-- the same on every run. `b_rise` is the one column that follows the row
-- order: each row raises its running max, so nothing that tracks the max
-- (a dynamic filter, say) can skip a row of it. The ORDER BY keeps that order
-- in the file.
--
-- Written to Parquet so that, for a plain scan of `r`, the min and max can come
-- from the file statistics.
COPY (
  SELECT
    CASE WHEN value % 97 = 0 THEN NULL ELSE h % (${RE_L_ROWS:-10000000} / 100) END AS b_sel,
    CASE WHEN value % 97 = 0 THEN NULL ELSE h % (${RE_L_ROWS:-10000000} / 2) END AS b_half,
    CASE WHEN value % 97 = 0 THEN NULL ELSE ${RE_L_ROWS:-10000000} + h END AS b_all,
    CASE WHEN value % 97 = 0 THEN NULL ELSE -1 - h END AS b_none,
    CASE WHEN value % 97 = 0 THEN NULL
         ELSE ${RE_L_ROWS:-10000000} - 1 - h % (${RE_L_ROWS:-10000000} / 100) END AS b_top,
    CASE WHEN value % 97 = 0 THEN NULL ELSE 5 END AS b_one,
    CASE WHEN value % 97 = 0 THEN NULL ELSE ${RE_L_ROWS:-10000000} + value END AS b_rise,
    value AS c
  FROM (
    SELECT value, (value * 2654435761) % ${RE_L_ROWS:-10000000} AS h
    FROM range(${RE_R_ROWS:-1000})
  ) t
  ORDER BY c
)
TO 'sql_benchmarks/range_exists/scratch/r.parquet'
STORED AS PARQUET;

CREATE EXTERNAL TABLE r
STORED AS PARQUET
LOCATION 'sql_benchmarks/range_exists/scratch/r.parquet';
