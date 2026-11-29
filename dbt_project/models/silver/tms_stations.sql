{{ config(materialized='table') }}

SELECT
    (data -> 'properties' ->> 'tmsNumber')::BIGINT AS tms_number,
    (data ->> 'id')::BIGINT AS feature_id,
    data -> 'geometry' ->> 'type' AS geometry_type,
    (data -> 'geometry' -> 'coordinates' ->> 0)::NUMERIC AS longitude,
    (data -> 'geometry' -> 'coordinates' ->> 1)::NUMERIC AS latitude,
    (data -> 'geometry' -> 'coordinates' ->> 2)::NUMERIC AS elevation,
    data -> 'properties' ->> 'name' AS name,
    (data -> 'properties' ->> 'bearing')::INTEGER AS bearing,
    (data -> 'properties' ->> 'dataUpdatedTime')::TIMESTAMPTZ AS data_updated_time,
    data -> 'properties' ->> 'collectionStatus' AS collection_status

FROM {{ source('raw', 'kafka_messages') }}

WHERE topic = 'tms.stations.reference.raw'

AND EXISTS (
    SELECT 1
    FROM {{ ref('tms_measurements') }} m
    WHERE m.station_id = (data ->> 'id')::BIGINT
      AND m.tms_number = (data -> 'properties' ->> 'tmsNumber')::BIGINT
)