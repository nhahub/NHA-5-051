
{{ config(
    materialized='incremental',
    incremental_strategy='append'
) }}

WITH work_type_records AS (
    SELECT
        id AS raw_message_id,

        data -> 'properties' ->> 'situationId'
            AS situation_id,

        (data -> 'properties' ->> 'version')::INTEGER
            AS version,

        (announcement_ordinality - 1)::INTEGER
            AS announcement_index,

        p.value ->> 'id' AS phase_id,

        (phase_ordinality - 1)::INTEGER AS phase_index,

        (work_type_ordinality - 1)::INTEGER
            AS work_type_index,

        w.value AS work_type,

        fetched_at,
        kafka_timestamp,
        record_index,
        ingested_at

    FROM {{ source('raw', 'kafka_messages') }}

    CROSS JOIN LATERAL jsonb_array_elements(
        data -> 'properties' -> 'announcements'
    ) WITH ORDINALITY AS a(announcement, announcement_ordinality)

    CROSS JOIN LATERAL jsonb_array_elements(
        COALESCE(
            announcement -> 'roadWorkPhases',
            '[]'::JSONB
        )
    ) WITH ORDINALITY AS p(value, phase_ordinality)

    CROSS JOIN LATERAL jsonb_array_elements(
        COALESCE(
            p.value -> 'workTypes',
            '[]'::JSONB
        )
    ) WITH ORDINALITY AS w(value, work_type_ordinality)

    WHERE topic = 'traffic.roadworks.raw'

    {% if is_incremental() %}
        AND id > (
            SELECT COALESCE(MAX(raw_message_id), 0)
            FROM {{ this }}
        )
    {% endif %}
)

SELECT
    raw_message_id,
    situation_id,
    version,
    announcement_index,
    phase_id,
    phase_index,
    work_type_index,

    NULLIF(TRIM(work_type ->> 'type'), '') AS work_type,

    NULLIF(TRIM(work_type ->> 'description'), '') AS description,

    fetched_at,
    kafka_timestamp,
    record_index,
    ingested_at

FROM work_type_records
