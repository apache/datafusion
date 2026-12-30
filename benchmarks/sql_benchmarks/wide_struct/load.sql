SET datafusion.catalog.information_schema = true;
SET datafusion.execution.target_partitions = 1;
SET datafusion.runtime.memory_limit = '512M';
SET datafusion.runtime.metadata_cache_limit = '100M';
CREATE EXTERNAL TABLE events STORED AS PARQUET LOCATION '${DATA_DIR}/wide_struct/${CASE}/data/';
