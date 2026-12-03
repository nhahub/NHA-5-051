
{{ config(materialized='table') }}

WITH working_hour_records AS (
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

        (working_hour_ordinality - 1)::INTEGER
            AS working_hour_index,

        wh.value AS working_hour,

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
            p.value -> 'workingHours',
            '[]'::JSONB
        )
    ) WITH ORDINALITY AS wh(value, working_hour_ordinality)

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
                working_hour_index
            ORDER BY
                fetched_at DESC,
                raw_message_id DESC
        ) AS row_number

    FROM working_hour_records
)

SELECT
    raw_message_id,
    situation_id,
    version,
    announcement_index,
    phase_id,
    phase_index,
    working_hour_index,

    working_hour ->> 'weekday' AS weekday,

    (working_hour ->> 'startTime')::TIME AS start_time,

    (working_hour ->> 'endTime')::TIME AS end_time,

    fetched_at,
    kafka_timestamp,
    record_index,
    ingested_at

FROM deduplicated
WHERE row_number = 1