{{ config(
    materialized='incremental',
    incremental_strategy='append'
) }}

WITH phase_records AS (

    SELECT
        id AS raw_message_id,

        data -> 'properties' ->> 'situationId'
            AS situation_id,

        (data -> 'properties' ->> 'version')::INTEGER
            AS version,

        (announcement_ordinality - 1)::INTEGER
            AS announcement_index,

        (phase_ordinality - 1)::INTEGER
            AS phase_index,

        p.value AS phase,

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
    phase_index,

    phase ->> 'id' AS phase_id,

    (phase -> 'timeAndDuration' ->> 'startTime')::TIMESTAMPTZ
        AS start_time,

    (phase -> 'timeAndDuration' ->> 'endTime')::TIMESTAMPTZ
        AS end_time,

    (phase ->> 'restrictionsLiftable')::BOOLEAN
        AS restrictions_liftable,

    phase ->> 'severity' AS severity,

    phase -> 'location' ->> 'description'
        AS location_description,

    phase -> 'location' ->> 'countryCode'
        AS location_country_code,

    phase -> 'location' ->> 'locationTableNumber'
        AS location_table_number,

    phase -> 'location' ->> 'locationTableVersion'
        AS location_table_version,

    phase -> 'locationDetails'
        AS location_details,

    phase -> 'location' ->> 'direction'
        AS road_direction,

    fetched_at,
    kafka_timestamp,
    record_index,
    ingested_at

FROM phase_records