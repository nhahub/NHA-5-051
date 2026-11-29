SELECT 1 AS duplicate_found
FROM {{ ref('traffic_roadworks') }}
GROUP BY situation_id, version
HAVING COUNT(*) > 1
