
{{ config(
    materialized='incremental',
    incremental_strategy='append'
) }}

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

    {% if is_incremental() %}
        AND id > (
            SELECT COALESCE(MAX(raw_message_id), 0)
            FROM {{ this }}
        )
    {% endif %}

)

SELECT *
FROM source_records
