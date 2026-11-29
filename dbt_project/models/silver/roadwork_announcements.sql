{{ config(materialized='table') }}

WITH announcement_records AS (

    SELECT
        id AS raw_message_id,

        data -> 'properties' ->> 'situationId'
            AS situation_id,

        (data -> 'properties' ->> 'version')::INTEGER
            AS version,

        (announcement_ordinality - 1)::INTEGER
            AS announcement_index,

        announcement.value AS announcement,

        fetched_at,
        kafka_timestamp,
        record_index,
        ingested_at

    FROM {{ source('raw', 'kafka_messages') }}

    CROSS JOIN LATERAL jsonb_array_elements(
        data -> 'properties' -> 'announcements'
    ) WITH ORDINALITY AS announcement(value, announcement_ordinality)

    WHERE topic = 'traffic.roadworks.raw'

),

deduplicated AS (

    SELECT
        *,

        ROW_NUMBER() OVER (
            PARTITION BY
                situation_id,
                version,
                announcement_index
            ORDER BY fetched_at DESC, raw_message_id DESC
        ) AS row_number

    FROM announcement_records

)

SELECT
    raw_message_id,

    situation_id,
    version,
    announcement_index,

    announcement ->> 'language' AS language,
    announcement ->> 'title' AS title,
    announcement ->> 'additionalInformation'
        AS additional_information,
    announcement ->> 'sender' AS sender,

    (announcement -> 'timeAndDuration' ->> 'startTime')
        ::TIMESTAMPTZ AS announcement_start_time,

    (announcement -> 'timeAndDuration' ->> 'endTime')
        ::TIMESTAMPTZ AS announcement_end_time,

    announcement -> 'location' ->> 'countryCode'
        AS location_country_code,

    announcement -> 'location' ->> 'description'
        AS location_description,

    announcement -> 'location' ->> 'tableNumber'
        AS location_table_number,

    announcement -> 'location' ->> 'tableVersion'
        AS location_table_version,

    announcement -> 'locationDetails'
        AS location_details,

    announcement -> 'locationOpenLr'
        AS location_open_lr,

    announcement -> 'earlyClosing'
        AS early_closing,

    fetched_at,
    kafka_timestamp,
    record_index,
    ingested_at

FROM deduplicated

WHERE row_number = 1