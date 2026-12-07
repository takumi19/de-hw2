SET TIME ZONE 'UTC';

SELECT b.batch_id, jsonb_array_length(b.payload->'features') AS features,
       a.batch_id IS NOT NULL AS applied
FROM stg.usgs_batches b LEFT JOIN ods.applied_batches a USING (batch_id)
ORDER BY b.batch_id;

SELECT (SELECT count(*) FROM ods.applied_batches) AS applied_batches,
       (SELECT count(*) FROM ods.earthquake_revisions) AS revisions,
       (SELECT count(*) FROM ods.earthquake_history) AS history_rows,
       (SELECT count(*) FROM ods.earthquakes) AS current_rows,
       (SELECT count(DISTINCT event_id) FROM ods.earthquakes) AS distinct_current_ids;

SELECT event_id, magnitude, valid_from, valid_to, is_current
FROM ods.earthquake_history
ORDER BY event_id, valid_from;

SELECT count(*) AS overlapping_intervals
FROM ods.earthquake_history a
JOIN ods.earthquake_history b ON a.event_id = b.event_id AND a.valid_from < b.valid_from
WHERE a.valid_to IS NULL OR a.valid_to > b.valid_from;
