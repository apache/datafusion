SELECT
    "CounterID",
    "URLHash",
    COUNT(*) AS page_views,
    covar_samp(
        CAST("ConnectTiming" AS DOUBLE),
        CAST("ResponseStartTiming" AS DOUBLE)
    ) AS timing_covariance
FROM hits
WHERE "IsRefresh" = 0
    AND "ConnectTiming" > 0
    AND "ResponseStartTiming" > 0
GROUP BY "CounterID", "URLHash"
HAVING COUNT(*) >= 100
ORDER BY timing_covariance DESC, "CounterID" ASC, "URLHash" ASC
LIMIT 10;
