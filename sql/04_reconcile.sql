SELECT dm.check_daily();
SELECT day, depth_band, events, max_mag, depth_sum
FROM dm.daily ORDER BY day, depth_band LIMIT 10;

SELECT coalesce(depth_band, 'Всего') AS category, sum(events) AS events,
       max(max_mag) AS max_mag, round(sum(depth_sum)/sum(events), 2) AS mean_depth
FROM dm.daily GROUP BY ROLLUP(depth_band) ORDER BY 1;

-- Независимый расчёт для фильтра «Средние».
SELECT count(DISTINCT event_id) AS events, max(magnitude) AS max_mag,
       round(avg(depth_km), 2) AS mean_depth
FROM ods.earthquakes
WHERE depth_km >= 70 AND depth_km < 300 AND magnitude >= 5;
