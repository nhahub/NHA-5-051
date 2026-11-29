{{ config(materialized='table') }}

SELECT
    id AS raw_message_id,

    (data ->> 'id')::BIGINT AS station_id,

    (data ->> 'dataUpdatedTime')::TIMESTAMPTZ
        AS data_updated_time,

    fetched_at,
    kafka_timestamp,
    record_index,
    ingested_at

FROM {{ source('raw', 'kafka_messages') }}

WHERE topic = 'weather.stations.data.raw'