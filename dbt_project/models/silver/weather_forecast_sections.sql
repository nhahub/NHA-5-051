{{ config(materialized='table') }}

SELECT
    id AS raw_message_id,

    data ->> 'id' AS forecast_section_id,

    data ->> 'type' AS feature_type,

    data -> 'geometry' ->> 'type' AS geometry_type,

    data -> 'geometry' -> 'coordinates' AS coordinates,

    (data -> 'properties' ->> 'length')::INTEGER
        AS length,

    data -> 'properties' -> 'linkIds' AS link_ids,

    (data -> 'properties' ->> 'roadNumber')::INTEGER
        AS road_number,

    data -> 'properties' ->> 'description'
        AS description,

    data -> 'properties' -> 'roadSegments'
        AS road_segments,

    (data -> 'properties' ->> 'roadSectionNumber')::INTEGER
        AS road_section_number,

    (data -> 'properties' ->> 'dataUpdatedTime')::TIMESTAMPTZ
        AS data_updated_time,

    (source_metadata ->> 'dataUpdatedTime')::TIMESTAMPTZ
        AS collection_updated_time

FROM {{ source('raw', 'kafka_messages') }}

WHERE topic = 'weather.forecast_sections.raw'