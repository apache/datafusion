-- `init` runs after `load`, so the CREATE TABLE in the load script runs
-- without the memory limit. The pool needs a limit, so set the limit first.
set datafusion.catalog.information_schema = true;
set datafusion.execution.target_partitions = 4;
set datafusion.runtime.memory_limit = '${LIMIT}';
set datafusion.runtime.memory_pool = '${POOL}';
