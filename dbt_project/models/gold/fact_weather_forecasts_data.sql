{{ config(materialized='table') }}

WITH forecasts AS (

    SELECT
        raw_message_id,

        forecast_section_id,

        section_updated_time,

        forecast_time::TIMESTAMPTZ AS forecast_time,

        forecast_type,
        forecast_name,
        daylight,

        road_temperature,
        temperature,
        wind_speed,
        wind_direction,

        overall_road_condition,
        weather_symbol,
        reliability,

        forecast_condition_reason,

        forecast_updated_time,
        snapshot_time,

        first_seen_at,
        last_seen_at,
        fetch_count

    FROM {{ ref('weather_forecasts_data') }}

)

SELECT
    f.forecast_section_id AS forecast_section_key,

    f.forecast_time,
    f.snapshot_time,

    (
        TO_CHAR(
            f.forecast_time AT TIME ZONE 'Europe/Helsinki',
            'YYYYMMDD'
        )
    )::INTEGER AS forecast_date_key,

    (
        TO_CHAR(
            f.snapshot_time AT TIME ZONE 'Europe/Helsinki',
            'YYYYMMDD'
        )
    )::INTEGER AS snapshot_date_key,

    f.forecast_type,
    f.forecast_name,

    f.daylight,

    f.road_temperature,
    f.temperature,
    f.wind_speed,
    f.wind_direction,

    f.overall_road_condition,
    f.weather_symbol,
    f.reliability,

    f.forecast_condition_reason,

    f.forecast_updated_time,
    f.section_updated_time,

    f.first_seen_at,
    f.last_seen_at,
    f.fetch_count,

    f.raw_message_id

FROM forecasts f

LEFT JOIN {{ ref('dim_weather_forecast_section') }} d
    ON f.forecast_section_id = d.forecast_section_key