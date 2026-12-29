SELECT a, b FROM plain_t WHERE (a = 'svc-0' AND b IN ('topic-0', 'topic-1'))
   OR (a = 'svc-1' AND b IN ('topic-1', 'topic-2'))
   OR (a = 'svc-2' AND b IN ('topic-2', 'topic-3'));
