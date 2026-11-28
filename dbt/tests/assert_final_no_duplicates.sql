-- A device has at most one reading per timestamp.
SELECT device_id, timestamp, COUNT(*) AS copies
FROM {{ ref('sensor_readings_final') }}
GROUP BY 1, 2
HAVING COUNT(*) > 1
