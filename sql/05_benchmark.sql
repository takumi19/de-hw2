-- Сравнение доступа к одному дню на масштабированной копии истории.
BEGIN;
CREATE TEMP TABLE bench AS
SELECT h.occurred_at + n * interval '31 days' AS occurred_at,
       h.is_current, h.depth_km, h.magnitude
FROM ods.earthquake_history h CROSS JOIN generate_series(0, 999) AS n;
ANALYZE bench;
SELECT count(*) AS input_rows FROM bench;
PREPARE one_day AS
SELECT CASE WHEN depth_km < 70 THEN 'Мелкие'
            WHEN depth_km < 300 THEN 'Средние' ELSE 'Глубокие' END AS band,
       count(*), max(magnitude), sum(depth_km)
FROM bench
WHERE is_current AND magnitude >= 5 AND depth_km >= 0
  AND occurred_at >= '2025-01-01 00:00:00+00'
  AND occurred_at <  '2025-01-02 00:00:00+00'
GROUP BY 1 ORDER BY 1;

EXECUTE one_day;
EXPLAIN (ANALYZE, BUFFERS, TIMING OFF) EXECUTE one_day;
CREATE INDEX bench_current_time ON bench (occurred_at) WHERE is_current;
EXECUTE one_day;
EXPLAIN (ANALYZE, BUFFERS, TIMING OFF) EXECUTE one_day;
DEALLOCATE one_day;
ROLLBACK;
