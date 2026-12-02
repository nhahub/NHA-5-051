{{ config(materialized='table') }}

SELECT
    (data -> 'properties' ->> 'id')::BIGINT AS id,
    data -> 'properties' ->> 'name' AS name,
    data -> 'properties' ->> 'state' AS state,
    data -> 'properties' ->> 'collectionStatus' AS collection_status,
    (data -> 'properties' ->> 'dataUpdatedTime')::TIMESTAMPTZ AS data_updated_time

FROM {{ source('raw', 'kafka_messages') }}

WHERE topic = 'weather.stations.reference.raw'

