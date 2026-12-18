-- p is a permutation of 0..rows (1000003 is a prime that does not divide rows), so the
-- rows of a group are spread over the whole input. The key columns of each query are
-- digits of p in a mixed radix, so its group count is the product of their ranges.
CREATE TABLE int_group_keys AS
SELECT CAST(p % 100 AS INT) AS a100,
       CAST(p / 100 % 100 AS INT) AS b100,
       CAST(p / 10000 % 100 AS INT) AS c100,
       CAST(p % 1000 AS INT) AS a1k,
       CAST(p / 1000 % 1000 AS INT) AS b1k,
       CASE WHEN p % 10 = 0 THEN NULL ELSE CAST(p % 1000 AS INT) END AS a1k_nulls,
       CAST(p % 4096 AS INT) AS a4k,
       CAST(p / 4096 % 4096 AS INT) AS b4k,
       CAST(p % 32 AS INT) AS a32,
       CAST(p / 32 % 32 AS INT) AS b32,
       CAST(p / 1024 % 32 AS INT) AS c32,
       CAST(p / 32768 % 32 AS INT) AS d32,
       arrow_cast(CAST(18262 + p % 3650 AS INT), 'Date32') AS day,
       p / 3650 % 300 AS store,
       p % 1000 * 2654435761 AS wide1,
       p / 1000 % 1000 * 4294967311 AS wide2,
       CAST(value / 50 AS INT) AS rising,
       CAST(value % 7 AS INT) AS a7,
       value % 1000 AS v
FROM (
  SELECT value, (value * 1000003) % ${INT_GROUP_KEYS_ROWS:-50000000} AS p
  FROM range(${INT_GROUP_KEYS_ROWS:-50000000})
);
