
{{ config(
    materialized='incremental',
    incremental_strategy='merge',
    unique_key=['situation_id', 'version']
) }}

WITH announcement_records AS (

    SELECT
        id AS raw_message_id,

        data ->> 'type' AS feature_type,

        data -> 'properties' ->> 'situationId'
            AS situation_id,

        (data -> 'properties' ->> 'version')::INTEGER
            AS version,

        data -> 'properties' ->> 'situationType'
            AS situation_type,

        data -> 'properties' ->> 'trafficAnnouncementType'
            AS traffic_announcement_type,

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

    WHERE topic = 'traffic.announcements.raw'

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
            PARTITION BY situation_id, version
            ORDER BY fetched_at DESC, raw_message_id DESC
        ) AS row_number,

        MIN(fetched_at) OVER (
            PARTITION BY situation_id, version
        ) AS first_seen_at,

        MAX(fetched_at) OVER (
            PARTITION BY situation_id, version
        ) AS last_seen_at,

        COUNT(*) OVER (
            PARTITION BY situation_id, version
        ) AS fetch_count

    FROM announcement_records

),

latest_records AS (

    SELECT *
    FROM deduplicated
    WHERE row_number = 1

)

SELECT
    current_record.raw_message_id,

    current_record.feature_type,

    current_record.situation_id,
    current_record.version,

    current_record.situation_type,
    current_record.traffic_announcement_type,

    current_record.release_time,
    current_record.version_time,
    current_record.data_updated_time,

    current_record.contact,

    current_record.geometry_type,
    current_record.geometry_coordinates,

    {% if is_incremental() %}

        LEAST(
            existing.first_seen_at,
            current_record.first_seen_at
        ) AS first_seen_at,

        GREATEST(
            existing.last_seen_at,
            current_record.last_seen_at
        ) AS last_seen_at,

        COALESCE(existing.fetch_count, 0)
            + current_record.fetch_count AS fetch_count,

    {% else %}

        current_record.first_seen_at,
        current_record.last_seen_at,
        current_record.fetch_count,

    {% endif %}

    current_record.fetched_at,
    current_record.kafka_timestamp,
    current_record.record_index,
    current_record.ingested_at

FROM latest_records current_record

{% if is_incremental() %}

LEFT JOIN {{ this }} existing
    ON current_record.situation_id = existing.situation_id
    AND current_record.version = existing.version

{% endif %}
