SELECT a, b FROM (
  SELECT split_part(split_part(tags, 'service:', 2), ',', 1) AS a,
         split_part(split_part(tags, 'topic:', 2), ',', 1) AS b,
         tags
  FROM tags_t
) WHERE tags = ''
   OR (a = 'svc-0' AND b IN ('topic-0', 'topic-1'))
   OR (a = 'svc-1' AND b IN ('topic-1', 'topic-2'))
   OR (a = 'svc-2' AND b IN ('topic-2', 'topic-3'));
