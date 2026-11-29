

SELECT
    raw_message_id,
    sensor_index,
    COUNT(*) AS duplicate_count
FROM {{ ref('tms_measurements') }}
GROUP BY
    raw_message_id,
    sensor_index
HAVING COUNT(*) > 1
