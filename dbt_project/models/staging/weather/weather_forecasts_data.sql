
{{ config(
    materialized='incremental',
    incremental_strategy='merge',
    unique_key=[
        'forecast_section_id',
        'forecast_time',
        'forecast_type',
        'snapshot_time'
    ]
) }}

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

    {% if is_incremental() %}

        AND id > (
            SELECT COALESCE(MAX(raw_message_id), 0)
            FROM {{ this }}
        )

    {% endif %}

),

deduplicated AS (

    SELECT
        *,

        ROW_NUMBER() OVER (
            PARTITION BY
                forecast_section_id,
                forecast_time,
                forecast_type,
                snapshot_time
            ORDER BY fetched_at DESC, raw_message_id DESC
        ) AS row_number,

        MIN(fetched_at) OVER (
            PARTITION BY
                forecast_section_id,
                forecast_time,
                forecast_type,
                snapshot_time
        ) AS batch_first_seen_at,

        MAX(fetched_at) OVER (
            PARTITION BY
                forecast_section_id,
                forecast_time,
                forecast_type,
                snapshot_time
        ) AS batch_last_seen_at,

        COUNT(*) OVER (
            PARTITION BY
                forecast_section_id,
                forecast_time,
                forecast_type,
                snapshot_time
        ) AS batch_fetch_count

    FROM source_records

),

latest_records AS (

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
        batch_first_seen_at,
        batch_last_seen_at,
        batch_fetch_count

    FROM deduplicated

    WHERE row_number = 1

)

{% if is_incremental() %}

, final AS (

    SELECT
        source.raw_message_id,
        source.forecast_section_id,
        source.section_updated_time,
        source.forecast_time,
        source.forecast_type,
        source.forecast_name,
        source.daylight,
        source.road_temperature,
        source.temperature,
        source.wind_speed,
        source.wind_direction,
        source.overall_road_condition,
        source.weather_symbol,
        source.reliability,
        source.forecast_condition_reason,
        source.forecast_updated_time,
        source.snapshot_time,

        CASE
            WHEN existing.first_seen_at IS NULL
                THEN source.batch_first_seen_at
            ELSE LEAST(
                existing.first_seen_at,
                source.batch_first_seen_at
            )
        END AS first_seen_at,

        GREATEST(
            existing.last_seen_at,
            source.batch_last_seen_at
        ) AS last_seen_at,

        COALESCE(existing.fetch_count, 0)
            + source.batch_fetch_count AS fetch_count

    FROM latest_records AS source

    LEFT JOIN {{ this }} AS existing
        ON  source.forecast_section_id = existing.forecast_section_id
        AND source.forecast_time = existing.forecast_time
        AND source.forecast_type = existing.forecast_type
        AND source.snapshot_time = existing.snapshot_time

)

{% else %}

, final AS (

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
        batch_first_seen_at AS first_seen_at,
        batch_last_seen_at AS last_seen_at,
        batch_fetch_count AS fetch_count

    FROM latest_records

)

{% endif %}

SELECT *
FROM final
