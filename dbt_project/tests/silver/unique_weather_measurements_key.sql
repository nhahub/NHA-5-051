SELECT 1 AS duplicate_found
FROM {{ ref('weather_measurements') }}
GROUP BY raw_message_id, sensor_index
HAVING COUNT(*) > 1
