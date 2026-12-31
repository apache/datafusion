SELECT a, b FROM (
  SELECT split_part(split_part(tags, 'service:', 2), ',', 1) AS a,
         split_part(split_part(tags, 'topic:', 2), ',', 1) AS b,
         tags
  FROM tags_t
) WHERE tags = ''
   OR (a = 'svc-0' AND b IN ('topic-0', 'topic-1'))
   OR (a = 'svc-1' AND b IN ('topic-1', 'topic-2'))
   OR (a = 'svc-2' AND b IN ('topic-2', 'topic-3'))
   OR (a = 'svc-3' AND b IN ('topic-3', 'topic-4'))
   OR (a = 'svc-4' AND b IN ('topic-4', 'topic-5'))
   OR (a = 'svc-5' AND b IN ('topic-5', 'topic-6'))
   OR (a = 'svc-6' AND b IN ('topic-6', 'topic-7'))
   OR (a = 'svc-7' AND b IN ('topic-7', 'topic-8'))
   OR (a = 'svc-8' AND b IN ('topic-8', 'topic-9'))
   OR (a = 'svc-9' AND b IN ('topic-9', 'topic-10'));
