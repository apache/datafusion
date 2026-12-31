CREATE TABLE tags_t AS
SELECT arrow_cast(concat('env:prod,service:svc-', value % 500, ',topic:topic-', (value / 500) % 50, ',version:v1'), 'Utf8') AS tags
FROM generate_series(0, 32767);

CREATE TABLE plain_t AS
SELECT arrow_cast(concat('svc-', value % 500), 'Utf8') AS a,
       arrow_cast(concat('topic-', (value / 500) % 50), 'Utf8') AS b
FROM generate_series(0, 32767);
