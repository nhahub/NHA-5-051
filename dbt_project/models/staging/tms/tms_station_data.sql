{{ config(
    materialized='incremental',
    incremental_strategy='append'
) }}

SELECT
    id AS raw_message_id,

    (data ->> 'id')::BIGINT AS station_id,

    (data ->> 'tmsNumber')::BIGINT AS tms_number,

    (data ->> 'dataUpdatedTime')::TIMESTAMPTZ
        AS data_updated_time,

    fetched_at,

    kafka_timestamp,

    record_index,

    ingested_at

FROM {{ source('raw', 'kafka_messages') }}

WHERE topic = 'tms.stations.data.raw'

{% if is_incremental() %}
    AND id > (
        SELECT COALESCE(MAX(raw_message_id), 0)
        FROM {{ this }}
    )
{% endif %}