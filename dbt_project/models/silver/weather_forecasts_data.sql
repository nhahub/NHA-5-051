{{ config(materialized='table') }}

WITH source_records AS (

    SELECT
        id AS raw_message_id,

        data ->> 'forecast_section_id' AS forecast_section_id,

        (data ->> 'section_updated_time')::TIMESTAMPTZ
            AS section_updated_time,

        data -> 'forecast' ->> 'time' AS forecast_time,

        data -> 'forecast' ->> 'type' AS forecast_type,

        data -> 'forecast' ->> 'forecastName' AS forecast_name,

        (data -> 'forecast' ->> 'daylight')::BOOLEAN AS daylight,

        (data -> 'forecast' ->> 'roadTemperature')::DOUBLE PRECISION
            AS road_temperature,

        (data -> 'forecast' ->> 'temperature')::DOUBLE PRECISION
            AS temperature,

        (data -> 'forecast' ->> 'windSpeed')::DOUBLE PRECISION
            AS wind_speed,

        (data -> 'forecast' ->> 'windDirection')::INTEGER
            AS wind_direction,

        data -> 'forecast' ->> 'overallRoadCondition'
            AS overall_road_condition,

        data -> 'forecast' ->> 'weatherSymbol'
            AS weather_symbol,

        data -> 'forecast' ->> 'reliability'
            AS reliability,

        data -> 'forecast' -> 'forecastConditionReason'
            AS forecast_condition_reason,

        (data -> 'forecast' ->> 'dataUpdatedTime')::TIMESTAMPTZ
            AS forecast_updated_time,

        (source_metadata ->> 'data_updated_time')::TIMESTAMPTZ
            AS snapshot_time,

        fetched_at

    FROM {{ source('raw', 'kafka_messages') }}

    WHERE topic = 'weather.forecasts.raw'

),

deduplicated AS (

    SELECT
        *,

        ROW_NUMBER() OVER (
            PARTITION BY
                forecast_section_id,
                forecast_time,
                snapshot_time
            ORDER BY fetched_at DESC, raw_message_id DESC
        ) AS row_number,

        MIN(fetched_at) OVER (
            PARTITION BY
                forecast_section_id,
                forecast_time,
                snapshot_time
        ) AS first_seen_at,

        MAX(fetched_at) OVER (
            PARTITION BY
                forecast_section_id,
                forecast_time,
                snapshot_time
        ) AS last_seen_at,

        COUNT(*) OVER (
            PARTITION BY
                forecast_section_id,
                forecast_time,
                snapshot_time
        ) AS fetch_count

    FROM source_records

)

SELECT
    raw_message_id,
    forecast_section_id,
    section_updated_time,
    forecast_time,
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

FROM deduplicated

WHERE row_number = 1