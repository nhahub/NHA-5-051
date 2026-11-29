{{ config(materialized='table') }}

WITH source_records AS (

    SELECT
        id AS raw_message_id,

        data -> 'properties' ->> 'id'
            AS maintenance_id,

        (data -> 'properties' ->> 'time')::TIMESTAMPTZ
            AS task_time,

        (data -> 'properties' ->> 'created')::TIMESTAMPTZ
            AS created_time,

        data -> 'properties' -> 'tasks'
            AS tasks,

        (data -> 'properties' ->> 'direction')::DOUBLE PRECISION
            AS direction,

        data -> 'properties' ->> 'domain'
            AS domain,

        data -> 'properties' ->> 'source'
            AS source,

        data -> 'geometry' ->> 'type'
            AS geometry_type,

        data -> 'geometry' -> 'coordinates'
            AS coordinates,

        (data -> 'geometry' -> 'coordinates' ->> 0)::DOUBLE PRECISION
            AS longitude,

        (data -> 'geometry' -> 'coordinates' ->> 1)::DOUBLE PRECISION
            AS latitude,

        (data -> 'geometry' -> 'coordinates' ->> 2)::DOUBLE PRECISION
            AS altitude,

        fetched_at

    FROM {{ source('raw', 'kafka_messages') }}

    WHERE topic = 'maintenance.routes.latest.raw'

),

deduplicated AS (

    SELECT
        *,

        ROW_NUMBER() OVER (
            PARTITION BY maintenance_id
            ORDER BY fetched_at DESC, raw_message_id DESC
        ) AS row_number,

        MIN(fetched_at) OVER (
            PARTITION BY maintenance_id
        ) AS first_seen_at,

        MAX(fetched_at) OVER (
            PARTITION BY maintenance_id
        ) AS last_seen_at,

        COUNT(*) OVER (
            PARTITION BY maintenance_id
        ) AS fetch_count

    FROM source_records

)

SELECT
    raw_message_id,
    maintenance_id,
    task_time,
    created_time,
    tasks,
    direction,
    domain,
    source,
    geometry_type,
    coordinates,
    longitude,
    latitude,
    altitude,
    first_seen_at,
    last_seen_at,
    fetch_count

FROM deduplicated

WHERE row_number = 1