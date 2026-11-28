{{ config(materialized='view') }}

-- Star schema joined back into one denormalised view for ad-hoc analysis.

SELECT
    f.reading_id,
    f.reading_timestamp,
    d.full_date,
    d.year,
    d.month,
    d.month_name,
    d.day,
    c.client,
    l.location,
    v.device,
    r.room,
    f.temperature,
    f.humidity,
    f.temp_change,
    f.temp_rate_per_min,
    f.true_anomaly,
    f.temp_change_24h,
    f.daily_avg_temp,
    f.daily_avg_change

FROM {{ ref('fact_sensor_reading') }} f
LEFT JOIN {{ ref('dim_date') }}     d ON d.date_id     = f.date_id
LEFT JOIN {{ ref('dim_company') }}  c ON c.client_id   = f.client_id
LEFT JOIN {{ ref('dim_location') }} l ON l.location_id = f.location_id
LEFT JOIN {{ ref('dim_device') }}   v ON v.device_id   = f.device_id
LEFT JOIN {{ ref('dim_room') }}     r ON r.room_id     = f.room_id
