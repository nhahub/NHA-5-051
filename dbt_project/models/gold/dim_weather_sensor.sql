{{ config(materialized='table') }}

SELECT
    ws.id AS sensor_key,

    ws.name AS sensor_name,

    ws.short_name,

    ws.unit,

    ws.accuracy,

    ws.description,

    wt.description_en,

    ws.sensor_value_descriptions,

    ws.data_updated_time

FROM {{ ref('weather_sensors') }} ws

LEFT JOIN {{ ref('weather_sensors_translation') }} wt
    ON TRIM(ws.description) = TRIM(wt.description)