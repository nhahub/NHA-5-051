{{ config(materialized='table') }}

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

)

SELECT
    raw_message_id,

    feature_type,

    situation_id,
    version,

    situation_type,
    traffic_announcement_type,

    release_time,
    version_time,
    data_updated_time,

    contact,

    geometry_type,
    geometry_coordinates,

    first_seen_at,
    last_seen_at,
    fetch_count,

    fetched_at,
    kafka_timestamp,
    record_index,
    ingested_at

FROM deduplicated

WHERE row_number = 1