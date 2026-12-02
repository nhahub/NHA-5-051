{{ config(materialized='table') }}

WITH source_records AS (

    SELECT
        id AS raw_message_id,

        data ->> 'situation_id' AS situation_id,

        data -> 'data' ->> '@id' AS record_id,

        (data -> 'data' ->> '@version')::INTEGER AS version,

        data -> 'data' ->> '@xsi:type' AS record_type,

        data -> 'data' ->> 'sit:probabilityOfOccurrence'
            AS probability_of_occurrence,

        data -> 'data' ->> 'sit:safetyRelatedMessage'
            AS safety_related_message,

        (data -> 'data' ->> 'sit:situationRecordCreationTime')::TIMESTAMPTZ
            AS creation_time,

        (data -> 'data' ->> 'sit:situationRecordVersionTime')::TIMESTAMPTZ
            AS version_time,

        (data -> 'data' ->> 'sit:situationRecordFirstSupplierVersionTime')::TIMESTAMPTZ
            AS first_supplier_version_time,

        data -> 'data' -> 'sit:validity' ->> 'com:validityStatus'
            AS validity_status,

        (
            data -> 'data'
                 -> 'sit:validity'
                 -> 'com:validityTimeSpecification'
                 ->> 'com:overallStartTime'
        )::TIMESTAMPTZ AS overall_start_time,

        (
            data -> 'data'
                 -> 'sit:validity'
                 -> 'com:validityTimeSpecification'
                 ->> 'com:overallEndTime'
        )::TIMESTAMPTZ AS overall_end_time,

        fetched_at,
        kafka_timestamp,
        record_index,
        ingested_at

    FROM {{ source('raw', 'kafka_messages') }}

    WHERE topic = 'traffic.datex2.raw'

),

deduplicated AS (

    SELECT
        *,

        ROW_NUMBER() OVER (
            PARTITION BY record_id, version
            ORDER BY fetched_at DESC, raw_message_id DESC
        ) AS row_number,

        MIN(fetched_at) OVER (
            PARTITION BY record_id, version
        ) AS first_seen_at,

        MAX(fetched_at) OVER (
            PARTITION BY record_id, version
        ) AS last_seen_at,

        COUNT(*) OVER (
            PARTITION BY record_id, version
        ) AS fetch_count

    FROM source_records

)

SELECT
    raw_message_id,
    situation_id,
    record_id,
    version,
    record_type,

    probability_of_occurrence,
    safety_related_message,

    creation_time,
    version_time,
    first_supplier_version_time,

    validity_status,
    overall_start_time,
    overall_end_time,

    first_seen_at,
    last_seen_at,
    fetch_count,

    fetched_at,
    kafka_timestamp,
    record_index,
    ingested_at

FROM deduplicated

WHERE row_number = 1