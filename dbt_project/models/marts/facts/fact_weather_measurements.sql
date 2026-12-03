{{ config(materialized='table') }}

WITH deduplicated_measurements AS (

    SELECT
        m.*,

        ROW_NUMBER() OVER (
            PARTITION BY
                m.station_id,
                m.sensor_id,
                m.measured_time
            ORDER BY
                m.fetched_at DESC,
                m.raw_message_id DESC
        ) AS row_number,

        MIN(m.fetched_at) OVER (
            PARTITION BY
                m.station_id,
                m.sensor_id,
                m.measured_time
        ) AS first_seen_at,

        MAX(m.fetched_at) OVER (
            PARTITION BY
                m.station_id,
                m.sensor_id,
                m.measured_time
        ) AS last_seen_at,

        COUNT(*) OVER (
            PARTITION BY
                m.station_id,
                m.sensor_id,
                m.measured_time
        ) AS fetch_count

    FROM {{ ref('weather_measurements') }} AS m

),

measurements AS (

    SELECT
        m.*,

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

    FROM deduplicated_measurements AS m
    WHERE m.row_number = 1

)

SELECT
    m.date_key,
    ws.weather_station_key,
    sen.sensor_key,

    m.measured_time,
    m.value,

    m.sensor_value_description_en,
    m.sensor_value_description_fi,

    m.first_seen_at,
    m.last_seen_at,
    m.fetch_count,

    m.raw_message_id,
    m.fetched_at

FROM measurements AS m

LEFT JOIN {{ ref('dim_weather_station') }} AS ws
    ON m.station_id = ws.weather_station_key

LEFT JOIN {{ ref('dim_weather_sensor') }} AS sen
    ON m.sensor_id = sen.sensor_key