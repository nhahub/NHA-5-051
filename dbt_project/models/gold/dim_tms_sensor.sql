{{ config(materialized='table') }}

SELECT
    s.id AS sensor_key,

    s.name AS sensor_name,

    s.short_name,

    s.unit,

    s.direction,

    s.description AS description_fi,

    t.description_en

FROM {{ ref('tms_sensors') }} AS s

LEFT JOIN {{ ref('tms_sensor_translations') }} AS t
    ON s.id = t.sensor_key