-- Builds `lineitem` in memory with the cardinalities of TPC-H SF1 that the
-- external_aggr binary depends on: 6M rows and 1.5M distinct l_orderkey.
-- The multiplier is coprime with 6000000, so the scrambled value is a
-- permutation of 0..6000000 and every l_orderkey appears exactly 4 times.
DROP TABLE IF EXISTS lineitem;

-- The table keeps the partitions of this query, so pin them here as well as
-- in init. Otherwise the measured scan has one partition per core.
set datafusion.execution.target_partitions = 4;

CREATE TABLE lineitem AS
SELECT ((value * 2654435761) % 6000000) / 4 AS l_orderkey,
       value % 10000 AS l_suppkey
FROM range(6000000);
