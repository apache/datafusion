DROP TABLE IF EXISTS l;
DROP TABLE IF EXISTS r;
reset datafusion.optimizer.enable_piecewise_merge_join;
reset datafusion.catalog.information_schema;
