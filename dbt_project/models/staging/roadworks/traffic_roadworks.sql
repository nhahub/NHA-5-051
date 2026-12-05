
{{ config(
    materialized='incremental',
    incremental_strategy='append'
) }}

WITH roadwork_records AS (

    SELECT
        id AS raw_message_id,

        data -> 'properties' ->> 'situationId'
            AS situation_id,

        (data -> 'properties' ->> 'version')::INTEGER
            AS version,

        data -> 'properties' ->> 'situationType'
            AS situation_type,

        (data -> 'properties' ->> 'releaseTime')::TIMESTAMPTZ
            AS release_time,

        (data -> 'properties' ->> 'versionTime')::TIMESTAMPTZ
            AS version_time,

        (data -> 'properties' ->> 'dataUpdatedTime')::TIMESTAMPTZ
            AS data_updated_time,

        data -> 'properties' -> 'contact'
            AS contact,

        data -> 'geometry' ->> 'type'
            AS geometry_type,

        data -> 'geometry' -> 'coordinates'
            AS geometry_coordinates,

        fetched_at,
        kafka_timestamp,
        record_index,
        ingested_at

    FROM {{ source('raw', 'kafka_messages') }}

    WHERE topic = 'traffic.roadworks.raw'

    {% if is_incremental() %}
        AND id > (
            SELECT COALESCE(MAX(raw_message_id), 0)
            FROM {{ this }}
        )
    {% endif %}
)

SELECT
    raw_message_id,

    situation_id,
    version,

    situation_type,

    release_time,
    version_time,
    data_updated_time,

    contact,

    geometry_type,
    geometry_coordinates,

    fetched_at AS first_seen_at,
    fetched_at AS last_seen_at,
    1::BIGINT AS fetch_count,

    fetched_at,
    kafka_timestamp,
    record_index,
    ingested_at

FROM roadwork_records
