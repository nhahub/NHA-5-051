
{{ config(materialized='table') }}

WITH restriction_records AS (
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

        (restriction_ordinality - 1)::INTEGER
            AS restriction_index,

        r.value AS restriction,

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
            p.value -> 'restrictions',
            '[]'::JSONB
        )
    ) WITH ORDINALITY AS r(value, restriction_ordinality)

    WHERE topic = 'traffic.roadworks.raw'
),

deduplicated AS (
    SELECT
        *,

        ROW_NUMBER() OVER (
            PARTITION BY
                situation_id,
                version,
                announcement_index,
                phase_index,
                restriction_index
            ORDER BY
                fetched_at DESC,
                raw_message_id DESC
        ) AS row_number

    FROM restriction_records
)

SELECT
    raw_message_id,
    situation_id,
    version,
    announcement_index,
    phase_id,
    phase_index,
    restriction_index,

    restriction ->> 'type' AS restriction_type,

    restriction -> 'restriction' ->> 'name'
    AS restriction_name,

    restriction -> 'restriction' ->> 'description'
    AS restriction_description,

    (restriction -> 'restriction' ->> 'quantity')::NUMERIC
    AS quantity,

    restriction -> 'restriction' ->> 'unit'
    AS unit,

    (restriction -> 'restriction' -> 'timeAndDuration' ->> 'startTime')
    ::TIMESTAMPTZ AS restriction_start_time,

    (restriction -> 'restriction' -> 'timeAndDuration' ->> 'endTime')
    ::TIMESTAMPTZ AS restriction_end_time,

    fetched_at,
    kafka_timestamp,
    record_index,
    ingested_at

FROM deduplicated
WHERE row_number = 1
