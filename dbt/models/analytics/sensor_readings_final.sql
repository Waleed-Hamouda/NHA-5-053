{{ config(
    materialized='incremental',
    unique_key=['device_id', 'timestamp'],
    incremental_strategy='merge'
) }}

-- Flat, analysis-ready table built from the star schema.
-- The last `lookback_days` are re-merged because daily averages change while a day is running.

SELECT
    f.reading_timestamp                  AS timestamp,
    c.client                             AS client,
    l.location                           AS site,
    v.device                             AS device_id,
    f.room_id                            AS room_id,
    r.room                               AS room_type,
    f.temperature                        AS temperature,
    f.humidity                           AS humidity,
    f.temp_change                        AS temp_change,
    f.temp_rate_per_min                  AS temp_rate_per_min,
    f.true_anomaly                       AS true_anomaly,
    CAST(f.reading_timestamp AS DATE)    AS date,
    f.temp_change_24h                    AS temp_change_24h,
    f.daily_avg_temp                     AS daily_avg_temp

FROM {{ ref('fact_sensor_reading') }} f
LEFT JOIN {{ ref('dim_company') }}  c ON c.client_id   = f.client_id
LEFT JOIN {{ ref('dim_location') }} l ON l.location_id = f.location_id
LEFT JOIN {{ ref('dim_device') }}   v ON v.device_id   = f.device_id
LEFT JOIN {{ ref('dim_room') }}     r ON r.room_id     = f.room_id

{% if is_incremental() %}
WHERE f.reading_timestamp >= (
    SELECT COALESCE(
               DATEADD('day', -{{ var('lookback_days') }}, DATE_TRUNC('day', MAX(t.timestamp))),
               '1900-01-01'::TIMESTAMP_NTZ
           )
    FROM {{ this }} t
)
{% endif %}

QUALIFY ROW_NUMBER() OVER (PARTITION BY v.device, f.reading_timestamp ORDER BY f.reading_id) = 1
