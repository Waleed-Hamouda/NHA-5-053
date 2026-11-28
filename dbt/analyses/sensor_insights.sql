-- Analytical queries on IOT_DB.ANALYTICS.SENSOR_READINGS_FINAL (times in UTC).

-- 1) Overview
SELECT
    COUNT(*)                    AS readings,
    COUNT(DISTINCT f.device_id) AS devices,
    MIN(f.timestamp)            AS first_reading,
    MAX(f.timestamp)            AS last_reading,
    COUNT_IF(f.true_anomaly)    AS anomaly_readings
FROM IOT_DB.ANALYTICS.SENSOR_READINGS_FINAL f;

-- 2) Completeness: fact rows vs final rows
SELECT
    (SELECT COUNT(*) FROM IOT_DB.DWH.FACT_SENSOR_READING)        AS fact_rows,
    (SELECT COUNT(*) FROM IOT_DB.ANALYTICS.SENSOR_READINGS_FINAL) AS final_rows;

-- 3) Anomalies per device
SELECT
    f.device_id, f.client, f.site, f.room_type,
    COUNT(*)                                             AS readings,
    COUNT_IF(f.true_anomaly)                             AS anomaly_readings,
    ROUND(100 * COUNT_IF(f.true_anomaly) / COUNT(*), 2)  AS anomaly_pct
FROM IOT_DB.ANALYTICS.SENSOR_READINGS_FINAL f
GROUP BY 1, 2, 3, 4
ORDER BY anomaly_pct DESC;

-- 4) Anomaly incidents: consecutive true_anomaly readings of a device are one incident
WITH x AS (
    SELECT
        f.device_id, f.timestamp, f.temperature, f.humidity, f.true_anomaly,
        LAG(f.true_anomaly) OVER (PARTITION BY f.device_id ORDER BY f.timestamp) AS prev_anomaly
    FROM IOT_DB.ANALYTICS.SENSOR_READINGS_FINAL f
),
y AS (
    SELECT
        *,
        SUM(IFF(true_anomaly AND NOT COALESCE(prev_anomaly, FALSE), 1, 0))
            OVER (PARTITION BY device_id ORDER BY timestamp ROWS UNBOUNDED PRECEDING) AS event_no
    FROM x
)
SELECT
    device_id,
    event_no,
    MIN(timestamp)                                     AS started_at,
    MAX(timestamp)                                     AS ended_at,
    DATEDIFF('second', MIN(timestamp), MAX(timestamp)) AS duration_sec,
    COUNT(*)                                           AS readings,
    MIN(temperature)                                   AS min_temp,
    MAX(temperature)                                   AS max_temp
FROM y
WHERE true_anomaly
GROUP BY device_id, event_no
ORDER BY started_at DESC
LIMIT 50;

-- 5) The biggest temperature jumps (fault starts and ends)
SELECT f.timestamp, f.device_id, f.temperature, f.temp_change, f.temp_rate_per_min, f.true_anomaly
FROM IOT_DB.ANALYTICS.SENSOR_READINGS_FINAL f
WHERE f.temp_rate_per_min IS NOT NULL
ORDER BY ABS(f.temp_rate_per_min) DESC
LIMIT 20;

-- 6) Daily trend per device
SELECT
    f.date, f.device_id,
    MAX(f.daily_avg_temp)                                AS daily_avg_temp,
    MIN(f.temperature)                                   AS min_temp,
    MAX(f.temperature)                                   AS max_temp,
    ROUND(100 * COUNT_IF(f.true_anomaly) / COUNT(*), 2)  AS anomaly_pct
FROM IOT_DB.ANALYTICS.SENSOR_READINGS_FINAL f
GROUP BY 1, 2
ORDER BY 1, 2;

-- 7) Change versus the same minute one day earlier
SELECT
    f.device_id,
    COUNT(f.temp_change_24h)            AS rows_compared,
    ROUND(AVG(f.temp_change_24h), 2)    AS avg_change_vs_yesterday,
    MAX(f.temp_change_24h)              AS biggest_rise,
    MIN(f.temp_change_24h)              AS biggest_drop
FROM IOT_DB.ANALYTICS.SENSOR_READINGS_FINAL f
GROUP BY f.device_id
ORDER BY f.device_id;

-- 8) Business view: % of readings without a true anomaly, per client and site
SELECT
    f.client, f.site,
    COUNT(*)                                                 AS readings,
    ROUND(100 * COUNT_IF(NOT f.true_anomaly) / COUNT(*), 2)  AS pct_normal
FROM IOT_DB.ANALYTICS.SENSOR_READINGS_FINAL f
GROUP BY 1, 2
ORDER BY pct_normal;

-- 9) Which room type is the most unstable?
SELECT
    f.room_type,
    ROUND(AVG(f.temperature), 2)     AS avg_temp,
    ROUND(STDDEV(f.temperature), 2)  AS stddev_temp,
    ROUND(AVG(f.humidity), 2)        AS avg_humidity,
    COUNT_IF(f.true_anomaly)         AS anomaly_readings
FROM IOT_DB.ANALYTICS.SENSOR_READINGS_FINAL f
GROUP BY f.room_type
ORDER BY stddev_temp DESC;

-- 10) Which hours of the day (UTC) have the most anomalies?
SELECT
    HOUR(f.timestamp)        AS hour_utc,
    COUNT_IF(f.true_anomaly) AS anomaly_readings,
    COUNT(*)                 AS readings
FROM IOT_DB.ANALYTICS.SENSOR_READINGS_FINAL f
GROUP BY 1
ORDER BY 1;

-- 11) Latest reading per device, with Cairo time
SELECT
    f.device_id, f.client, f.site, f.room_type,
    f.temperature, f.humidity, f.true_anomaly,
    CONVERT_TIMEZONE('UTC', 'Africa/Cairo', f.timestamp) AS time_cairo
FROM IOT_DB.ANALYTICS.SENSOR_READINGS_FINAL f
QUALIFY ROW_NUMBER() OVER (PARTITION BY f.device_id ORDER BY f.timestamp DESC) = 1
ORDER BY f.device_id;

-- 12) Device liveness from RAW
SELECT
    r.device_id,
    MAX(TO_TIMESTAMP_NTZ(r.ts))                                        AS last_seen_utc,
    DATEDIFF('second', MAX(TO_TIMESTAMP_NTZ(r.ts)), SYSDATE())         AS seconds_since_last,
    IFF(DATEDIFF('second', MAX(TO_TIMESTAMP_NTZ(r.ts)), SYSDATE()) <= 120, 'ONLINE', 'OFFLINE') AS status
FROM IOT_DB.RAW.SENSOR_READINGS r
GROUP BY r.device_id
ORDER BY r.device_id;
