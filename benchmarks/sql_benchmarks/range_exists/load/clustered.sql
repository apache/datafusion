-- `l` written in key order, plus the shared subquery table `r`.
--
-- `a` follows the row order, so each row group holds a disjoint range of keys.
-- A plan that turns the subquery into a filter on `a` can then skip whole row
-- groups by their min/max statistics. Every 1009th `a` is NULL: a NULL key
-- matches nothing, so `NOT EXISTS` keeps it and `EXISTS` drops it.
--
-- The ORDER BY is load-bearing. Without it the write order depends on the
-- physical plan, and an interleaving repartition would destroy the clustering
-- this layout exists to measure.
--
-- Knobs: RE_L_ROWS (a multiple of 100), RE_RG_SIZE (Parquet row-group size).
COPY (
  SELECT
    CASE WHEN value % 1009 = 0 THEN NULL ELSE value END AS a,
    value % 10 AS p,
    (value * 7) % 1000003 AS v
  FROM range(${RE_L_ROWS:-10000000})
  ORDER BY value
)
TO 'sql_benchmarks/range_exists/scratch/l_clustered.parquet'
STORED AS PARQUET
OPTIONS ('format.max_row_group_size' '${RE_RG_SIZE:-1000000}');

CREATE EXTERNAL TABLE l
STORED AS PARQUET
LOCATION 'sql_benchmarks/range_exists/scratch/l_clustered.parquet';
