
{{ config(materialized='table') }}

SELECT
    (data ->> 'id')::BIGINT AS id,
    data ->> 'name' AS name,
    data ->> 'shortName' AS short_name,
    data ->> 'unit' AS unit,
    
    data ->> 'direction' AS direction,
    data ->> 'description' AS description

FROM {{ source('raw', 'kafka_messages') }}

WHERE topic = 'tms.sensors.reference.raw'

AND EXISTS (
    SELECT 1
    FROM {{ ref('tms_measurements') }} m
    WHERE m.sensor_id = (data ->> 'id')::BIGINT
)