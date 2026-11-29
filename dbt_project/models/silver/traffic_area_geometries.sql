{{ config(materialized='table') }}

WITH source_records AS (

    SELECT
        id AS raw_message_id,

        (data -> 'properties' ->> 'locationCode')::BIGINT
            AS location_code,

        data -> 'properties' ->> 'name'
            AS name,

        data -> 'properties' ->> 'type'
            AS area_type,

        (data -> 'properties' ->> 'effectiveDate')::TIMESTAMPTZ
            AS effective_date,

        data -> 'geometry' ->> 'type'
            AS geometry_type,

        data -> 'geometry' -> 'coordinates'
            AS geometry_coordinates,

        fetched_at

    FROM {{ source('raw', 'kafka_messages') }}

    WHERE topic = 'traffic.area_geometries.reference.raw'
),

ranked_records AS (

    SELECT
        *,

        ROW_NUMBER() OVER (
            PARTITION BY location_code
            ORDER BY
                effective_date DESC NULLS LAST,
                fetched_at DESC,
                raw_message_id DESC
        ) AS row_number

    FROM source_records

    WHERE location_code IS NOT NULL
)

SELECT
    location_code,
    name,
    area_type,
    effective_date,
    geometry_type,
    geometry_coordinates

FROM ranked_records

WHERE row_number = 1