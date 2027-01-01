SELECT
    count(*) AS matched,
    count(attributes['key_0001']) AS present,
    sum(CAST(attributes['key_0001'] AS BIGINT)) AS total
FROM events
WHERE attributes['key_0000'] = 'v1';
