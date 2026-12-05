{{
    config(materialized='table')
}}

WITH measurements AS (

    SELECT
        m.station_id,
        m.sensor_id,
        m.measured_time,
        m.value,
        m.sensor_value_description_en,
        m.sensor_value_description_fi,
        m.raw_message_id,
        m.fetched_at,

        (
            EXTRACT(
                YEAR FROM m.measured_time AT TIME ZONE 'Europe/Helsinki'
            ) * 10000
            +
            EXTRACT(
                MONTH FROM m.measured_time AT TIME ZONE 'Europe/Helsinki'
            ) * 100
            +
            EXTRACT(
                DAY FROM m.measured_time AT TIME ZONE 'Europe/Helsinki'
            )
        )::INTEGER AS date_key

    FROM {{ ref('weather_measurements') }} AS m

)

SELECT
    m.date_key,
    ws.weather_station_key,
    sen.sensor_key,

    m.measured_time,
    m.value,

    m.sensor_value_description_en,
    m.sensor_value_description_fi,

    m.raw_message_id,
    m.fetched_at

FROM measurements AS m

LEFT JOIN {{ ref('dim_weather_station') }} AS ws
    ON m.station_id = ws.weather_station_key

LEFT JOIN {{ ref('dim_weather_sensor') }} AS sen
    ON m.sensor_id = sen.sensor_key