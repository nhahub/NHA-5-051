
{{ config(materialized='table') }}

WITH source_records AS (

    SELECT
        id AS raw_message_id,

        (data -> 'properties' ->> 'locationCode')::BIGINT
            AS location_code,

        (data ->> 'id')::BIGINT
            AS feature_id,

        data -> 'properties' ->> 'urban' AS urban,

        (data -> 'properties' ->> 'areaRef')::BIGINT
            AS area_ref,

        data -> 'properties' ->> 'geocode'
            AS geocode,

        data -> 'properties' ->> 'roadName'
            AS road_name,

        data -> 'properties' ->> 'firstName'
            AS first_name,

        data -> 'properties' ->> 'secondName'
            AS second_name,

        (data -> 'properties' ->> 'linearRef')::BIGINT
            AS linear_ref,

        (data -> 'properties' ->> 'negOffset')::BIGINT
            AS neg_offset,

        (data -> 'properties' ->> 'posOffset')::BIGINT
            AS pos_offset,

        data -> 'properties' ->> 'subtypeCode'
            AS subtype_code,

        data -> 'properties' ->> 'orderOfPoint'
            AS order_of_point,

        data -> 'properties' ->> 'roadJunction'
            AS road_junction,

        (data -> 'geometry' ->  'coordinates' ->> 0)::NUMERIC
            AS longitude,

        (data -> 'geometry' ->  'coordinates' ->> 1)::NUMERIC
            AS latitude,

        data -> 'properties' -> 'coordinatesETRS89'
            AS coordinates_etrs89,

        data -> 'properties' ->> 'locationVersion'
            AS location_version,

        (data -> 'properties' ->> 'dataUpdatedTime')::TIMESTAMPTZ
            AS data_updated_time,

        source_metadata ->> 'locationsVersion'
            AS locations_version,

        fetched_at,
        kafka_timestamp,
        record_index,
        ingested_at

    FROM {{ source('raw', 'kafka_messages') }}

    WHERE topic = 'traffic.locations.reference.raw'
),

ranked_records AS (

    SELECT
        *,

        ROW_NUMBER() OVER (
            PARTITION BY location_code
            ORDER BY
                data_updated_time DESC NULLS LAST,
                fetched_at DESC,
                raw_message_id DESC
        ) AS row_number

    FROM source_records

    WHERE location_code IS NOT NULL
)

SELECT
    raw_message_id,
    location_code,
    feature_id,
    urban,
    area_ref,
    geocode,
    road_name,
    first_name,
    second_name,
    linear_ref,
    neg_offset,
    pos_offset,
    subtype_code,
    order_of_point,
    road_junction,
    longitude,
    latitude,
    coordinates_etrs89,
    location_version,
    data_updated_time,
    locations_version,
    fetched_at,
    kafka_timestamp,
    record_index,
    ingested_at

FROM ranked_records

WHERE row_number = 1
