{{ config(
    materialized='incremental',
    unique_key=['device_id', 'reading_timestamp'],
    incremental_strategy='merge'
) }}

-- One row per clean reading with the calculated metrics.
-- Incremental runs recalculate the last `lookback_days` and merge on device + timestamp,
-- so reloading RAW never creates duplicates.

WITH load_window AS (

    {% if is_incremental() %}
    SELECT COALESCE(
               DATEADD('day', -{{ var('lookback_days') }}, DATE_TRUNC('day', MAX(reading_timestamp))),
               '1900-01-01'::TIMESTAMP_NTZ
           ) AS window_start
    FROM {{ this }}
    {% else %}
    SELECT '1900-01-01'::TIMESTAMP_NTZ AS window_start
    {% endif %}

),

-- the load window plus one extra day for LAG and the 24h comparison
src AS (

    SELECT
        reading_id,
        reading_timestamp   AS ts,
        client,
        site,
        device_id           AS device,
        room_type           AS room,
        temperature,
        humidity
    FROM {{ ref('stg_sensor_readings') }}
    WHERE reading_timestamp >= (SELECT DATEADD('day', -1, window_start) FROM load_window)

),

flagged AS (

    SELECT
        *,
        (temperature < {{ var('temp_min') }} OR temperature > {{ var('temp_max') }}
         OR humidity < {{ var('hum_min') }}  OR humidity > {{ var('hum_max') }}) AS is_out_of_range
    FROM src

),

lagged AS (

    SELECT
        *,
        LAG(temperature)     OVER (PARTITION BY device ORDER BY ts) AS prev_temp,
        LAG(ts)              OVER (PARTITION BY device ORDER BY ts) AS prev_ts,
        LAG(is_out_of_range) OVER (PARTITION BY device ORDER BY ts) AS prev_out
    FROM flagged

),

-- streak_no numbers each run of consecutive out-of-range readings
steps AS (

    SELECT
        *,
        temperature - prev_temp                        AS delta,
        DATEDIFF('millisecond', prev_ts, ts) / 1000.0  AS gap_sec,
        SUM(IFF(is_out_of_range AND NOT COALESCE(prev_out, FALSE), 1, 0))
            OVER (PARTITION BY device ORDER BY ts ROWS UNBOUNDED PRECEDING) AS streak_no
    FROM lagged

),

streaks AS (

    SELECT
        *,
        COUNT_IF(is_out_of_range) OVER (PARTITION BY device, streak_no) AS streak_len,
        IFF(gap_sec <= {{ var('max_gap_sec') }}, delta, NULL)           AS chg
    FROM steps

),

minute_avg AS (

    SELECT
        device,
        DATE_TRUNC('minute', ts) AS minute_ts,
        AVG(temperature)         AS avg_temp
    FROM src
    GROUP BY 1, 2

),

calc AS (

    SELECT
        s.reading_id,
        TO_NUMBER(TO_CHAR(s.ts::DATE, 'YYYYMMDD'))                                    AS date_id,
        co.client_id,
        lo.location_id,
        de.device_id,
        ro.room_id,
        s.ts                                                                          AS reading_timestamp,
        s.temperature,
        s.humidity,
        ROUND(s.chg, 2)                                                               AS temp_change,
        ROUND(s.chg * 60 / NULLIF(s.gap_sec, 0), 2)                                   AS temp_rate_per_min,
        COALESCE(s.is_out_of_range AND s.streak_len >= {{ var('min_consecutive') }}, FALSE) AS true_anomaly,
        ROUND(s.temperature - y.avg_temp, 2)                                          AS temp_change_24h,
        ROUND(AVG(s.temperature) OVER (PARTITION BY s.device, s.ts::DATE), 2)         AS daily_avg_temp,
        ROUND(AVG(s.chg)         OVER (PARTITION BY s.device, s.ts::DATE), 4)         AS daily_avg_change
    FROM streaks s
    LEFT JOIN minute_avg y
           ON y.device = s.device
          AND y.minute_ts = DATEADD('day', -1, DATE_TRUNC('minute', s.ts))
    LEFT JOIN {{ ref('dim_company') }}  co ON co.client   = s.client
    LEFT JOIN {{ ref('dim_location') }} lo ON lo.location = s.site
    LEFT JOIN {{ ref('dim_device') }}   de ON de.device   = s.device
    LEFT JOIN {{ ref('dim_room') }}     ro ON ro.room     = s.room

)

SELECT *
FROM calc
WHERE reading_timestamp >= (SELECT window_start FROM load_window)
