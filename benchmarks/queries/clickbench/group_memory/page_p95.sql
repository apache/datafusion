SELECT
    "CounterID",
    "URLHash",
    COUNT(*) AS page_views,
    PERCENTILE_CONT(0.95) WITHIN GROUP (
        ORDER BY CAST("ResponseStartTiming" AS DOUBLE)
    ) AS p95
FROM hits
WHERE "IsRefresh" = 0
    AND "ResponseStartTiming" > 0
GROUP BY "CounterID", "URLHash"
HAVING COUNT(*) >= 100
ORDER BY p95 DESC, "CounterID" ASC, "URLHash" ASC
LIMIT 10;
