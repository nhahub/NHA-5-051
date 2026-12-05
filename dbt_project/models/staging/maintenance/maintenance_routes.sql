
{{ config(
    materialized='incremental',
    incremental_strategy='append'
) }}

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

    {% if is_incremental() %}

        AND id > (
            SELECT COALESCE(MAX(raw_message_id), 0)
            FROM {{ this }}
        )

    {% endif %}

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
    fetched_at,

    fetched_at AS first_seen_at,
    fetched_at AS last_seen_at,
    1::BIGINT AS fetch_count

FROM source_records
