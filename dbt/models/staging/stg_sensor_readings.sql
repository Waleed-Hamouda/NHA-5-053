-- Clean readings: trimmed text, valid values only, one row per device and timestamp (UTC).

SELECT
    ID                       AS READING_ID,
    TO_TIMESTAMP_NTZ(TS)     AS READING_TIMESTAMP,
    TRIM(DEVICE_ID)          AS DEVICE_ID,
    TRIM(CLIENT)             AS CLIENT,
    TRIM(SITE)               AS SITE,
    TRIM(ROOM_TYPE)          AS ROOM_TYPE,
    TEMPERATURE,
    HUMIDITY,
    KAFKA_OFFSET,
    INGESTED_AT

FROM {{ source('raw', 'SENSOR_READINGS') }}

WHERE DEVICE_ID IS NOT NULL
  AND TRIM(DEVICE_ID) != ''
  AND TS IS NOT NULL
  AND TEMPERATURE BETWEEN -50 AND 100
  AND HUMIDITY BETWEEN 0 AND 100

-- Kafka retries can deliver the same reading twice
QUALIFY ROW_NUMBER() OVER (PARTITION BY DEVICE_ID, TS ORDER BY ID) = 1
