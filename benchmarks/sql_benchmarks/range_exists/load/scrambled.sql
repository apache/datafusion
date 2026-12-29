-- `l` with the same rows as load/clustered.sql, but with `a` scrambled across
-- the file. Every row group then spans almost the whole key range, so no row
-- group can be skipped by its statistics. This is the control for pruning:
-- whatever a plan gains here comes from the join work alone.
--
-- `a` is `value` times a fixed odd multiplier that is not a multiple of 5,
-- modulo RE_L_ROWS. For the default 10^7 rows that is a permutation of
-- 0..RE_L_ROWS before the NULLs are applied. The NULLs sit on the same rows as in
-- the clustered layout, so they replace different keys, and `v` follows the row
-- number, not `a`. Results therefore differ slightly between the two layouts.
COPY (
  SELECT
    CASE WHEN value % 1009 = 0 THEN NULL
         ELSE (value * 2654435761) % ${RE_L_ROWS:-10000000} END AS a,
    value % 10 AS p,
    (value * 7) % 1000003 AS v
  FROM range(${RE_L_ROWS:-10000000})
  ORDER BY value
)
TO 'sql_benchmarks/range_exists/scratch/l_scrambled.parquet'
STORED AS PARQUET
OPTIONS ('format.max_row_group_size' '${RE_RG_SIZE:-1000000}');

CREATE EXTERNAL TABLE l
STORED AS PARQUET
LOCATION 'sql_benchmarks/range_exists/scratch/l_scrambled.parquet';
