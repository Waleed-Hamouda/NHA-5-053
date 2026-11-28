-- The final table holds exactly one row per fact row.
SELECT 'row counts differ' AS problem
WHERE (SELECT COUNT(*) FROM {{ ref('sensor_readings_final') }})
   != (SELECT COUNT(*) FROM {{ ref('fact_sensor_reading') }})
