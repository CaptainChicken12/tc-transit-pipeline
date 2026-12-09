SELECT *
FROM transit_raw.vehicle_positions
LIMIT 20;

SELECT COUNT(*) AS total_observations
FROM transit_raw.vehicle_positions;

-- Observations by date
SELECT
    ingestion_date,
    COUNT(*) AS total_observations
FROM transit_raw.vehicle_positions
GROUP BY ingestion_date
ORDER BY ingestion_date DESC;

-- Most frequently observed routes
SELECT
    route_id,
    COUNT(*) AS observation_count,
    COUNT(DISTINCT vehicle_id) AS unique_vehicles
FROM transit_raw.vehicle_positions
WHERE ingestion_date = '2026-12-09'
    AND route_id IS NOT NULL
GROUP BY route_id
ORDER BY observation_count DESC
LIMIT 10;

-- Potential duplicates
SELECT
    vehicle_id,
    event_timestamp,
    COUNT(*) AS occurrences
FROM transit_raw.vehicle_positions
WHERE event_timestamp IS NOT NULL
    AND ingestion_date = '2026-12-09'
GROUP BY
    vehicle_id,
    event_timestamp
HAVING COUNT(*) > 1
ORDER BY occurrences DESC
LIMIT 20;