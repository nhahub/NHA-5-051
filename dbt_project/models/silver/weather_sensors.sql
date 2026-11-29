{{ config(materialized='table') }}

SELECT
    (data ->> 'id')::BIGINT AS id,
    data ->> 'name' AS name,
    data ->> 'unit' AS unit,
    (data ->> 'accuracy')::NUMERIC AS accuracy,
    data ->> 'shortName' AS short_name,
    data ->> 'description' AS description,
    data -> 'sensorValueDescriptions' AS sensor_value_descriptions,
    (data ->> 'dataUpdatedTime')::TIMESTAMPTZ AS data_updated_time

FROM {{ source('raw', 'kafka_messages') }}

WHERE topic = 'weather.sensors.reference.raw'

AND EXISTS (
    SELECT 1
    FROM {{ ref('weather_measurements') }} m
    WHERE m.sensor_id = (data ->> 'id')::BIGINT
)