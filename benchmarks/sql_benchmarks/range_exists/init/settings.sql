-- Session settings for the range_exists suite. `init` runs after `load`, so
-- these apply to the asserts and the measured query.
--
-- information_schema is enabled so the template can assert that the PWMJ flag
-- took effect.
set datafusion.catalog.information_schema = true;
set datafusion.optimizer.enable_piecewise_merge_join = ${RE_PWMJ:-false};
