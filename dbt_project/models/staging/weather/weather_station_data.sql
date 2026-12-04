
{{ config(
    materialized='incremental',
    incremental_strategy='merge',
    unique_key='station_id'
) }}

WITH source_messages AS (

    SELECT DISTINCT ON (
        (m.data ->> 'id')::BIGINT
    )
        m.id,
        m.data,
        m.fetched_at,
        m.kafka_timestamp,
        m.record_index,
        m.ingested_at

    FROM {{ source('raw', 'kafka_messages') }} AS m

    WHERE m.topic = 'weather.stations.data.raw'

    {% if is_incremental() %}
        AND m.id > (
            SELECT COALESCE(MAX(raw_message_id), 0)
            FROM {{ this }}
        )
    {% endif %}

    ORDER BY
        (m.data ->> 'id')::BIGINT,
        m.id DESC

),

station_data AS (

    SELECT
        id AS raw_message_id,

        (data ->> 'id')::BIGINT AS station_id,

        (data ->> 'dataUpdatedTime')::TIMESTAMPTZ
            AS data_updated_time,

        fetched_at,
        kafka_timestamp,
        record_index,
        ingested_at

    FROM source_messages

)

{% if is_incremental() %}

, final AS (

    SELECT
        source.raw_message_id,
        source.station_id,

        CASE
            WHEN existing.data_updated_time IS NOT NULL
                 AND (
                     source.data_updated_time IS NULL
                     OR source.data_updated_time < existing.data_updated_time
                 )
            THEN existing.data_updated_time

            ELSE source.data_updated_time
        END AS data_updated_time,

        source.fetched_at,
        source.kafka_timestamp,
        source.record_index,
        source.ingested_at

    FROM station_data AS source

    LEFT JOIN {{ this }} AS existing
        ON source.station_id = existing.station_id

)

{% else %}

, final AS (

    SELECT *
    FROM station_data

)

{% endif %}

SELECT *
FROM final
