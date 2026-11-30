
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
