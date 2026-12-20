-- Run statements individually in the Databricks SQL editor. All times UTC.
SET TIME ZONE 'UTC';

SELECT scheduled_ts, MIN(retrieved_ts) AS retrieved_ts,
       COUNT(*) AS total_records, COUNT(DISTINCT station_id) AS unique_stations,
       COUNT(*) - COUNT(DISTINCT station_id) AS duplicate_or_null_ids,
       COUNT_IF(retrieved_ts IS NULL) AS missing_timestamps
FROM workspace.default.citibike_station_status_history
GROUP BY scheduled_ts
ORDER BY scheduled_ts DESC;

-- Expected: zero rows across the entire history.
SELECT station_id, scheduled_ts, COUNT(*) AS copies
FROM workspace.default.citibike_station_status_history
GROUP BY station_id, scheduled_ts
HAVING COUNT(*) > 1;

-- Independently report timestamp and identifier problems.
SELECT scheduled_ts, COUNT(*) AS invalid_rows
FROM workspace.default.citibike_station_status_history
WHERE scheduled_ts IS NULL OR retrieved_ts IS NULL
   OR station_id IS NULL OR TRIM(station_id) = ''
GROUP BY scheduled_ts ORDER BY scheduled_ts DESC;

DESCRIBE HISTORY workspace.default.citibike_station_status_history LIMIT 10;
