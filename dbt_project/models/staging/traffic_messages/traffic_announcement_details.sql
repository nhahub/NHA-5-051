
{{ config(
    materialized='incremental',
    incremental_strategy='merge',
    unique_key=[
        'situation_id',
        'version',
        'announcement_index'
    ]
) }}

WITH announcement_records AS (

    SELECT
        id AS raw_message_id,

        data -> 'properties' ->> 'situationId'
            AS situation_id,

        (data -> 'properties' ->> 'version')::INTEGER
            AS version,

        (announcement_ordinality - 1)::INTEGER
            AS announcement_index,

        a.value AS announcement,

        fetched_at,
        kafka_timestamp,
        record_index,
        ingested_at

    FROM {{ source('raw', 'kafka_messages') }}

    CROSS JOIN LATERAL jsonb_array_elements(
        data -> 'properties' -> 'announcements'
    ) WITH ORDINALITY AS a(value, announcement_ordinality)

    WHERE topic = 'traffic.announcements.raw'

    {% if is_incremental() %}
        AND id > (
            SELECT COALESCE(MAX(raw_message_id), 0)
            FROM {{ this }}
        )
    {% endif %}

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

),

location_data AS (

    SELECT
        *,

        announcement -> 'location' AS location,

        announcement -> 'locationDetails'
            -> 'roadAddressLocation' AS road_address_location,

        announcement -> 'timeAndDuration' AS time_and_duration

    FROM deduplicated

)

SELECT
    raw_message_id,

    situation_id,
    version,
    announcement_index,

    announcement ->> 'language' AS language,
    announcement ->> 'title' AS title,
    announcement ->> 'sender' AS sender,

    announcement ->> 'additionalInformation'
        AS additional_information,

    announcement ->> 'comment' AS comment,

    (time_and_duration ->> 'startTime')::TIMESTAMPTZ
        AS start_time,

    (time_and_duration ->> 'endTime')::TIMESTAMPTZ
        AS end_time,

    location ->> 'countryCode' AS location_country_code,
    location ->> 'description' AS location_description,

    (location ->> 'locationTableNumber')::INTEGER
        AS location_table_number,

    location ->> 'locationTableVersion'
        AS location_table_version,

    road_address_location ->> 'direction'
        AS road_direction,

    -- Primary Point

    road_address_location -> 'primaryPoint' ->> 'country'
        AS primary_country,

    road_address_location -> 'primaryPoint' ->> 'province'
        AS primary_province,

    road_address_location -> 'primaryPoint' ->> 'municipality'
        AS primary_municipality,

    (road_address_location -> 'primaryPoint'
        -> 'roadAddress' ->> 'road')::INTEGER
        AS primary_road,

    (road_address_location -> 'primaryPoint'
        -> 'roadAddress' ->> 'roadSection')::INTEGER
        AS primary_road_section,

    (road_address_location -> 'primaryPoint'
        -> 'roadAddress' ->> 'distance')::INTEGER
        AS primary_road_distance,

    road_address_location -> 'primaryPoint'
        -> 'alertCLocation' ->> 'name'
        AS primary_alert_location_name,

    (road_address_location -> 'primaryPoint'
        -> 'alertCLocation' ->> 'locationCode')::INTEGER
        AS primary_alert_location_code,

    (road_address_location -> 'primaryPoint'
        -> 'alertCLocation' ->> 'distance')::INTEGER
        AS primary_alert_location_distance,

    -- Secondary Point

    road_address_location -> 'secondaryPoint' ->> 'country'
        AS secondary_country,

    road_address_location -> 'secondaryPoint' ->> 'province'
        AS secondary_province,

    road_address_location -> 'secondaryPoint' ->> 'municipality'
        AS secondary_municipality,

    (road_address_location -> 'secondaryPoint'
        -> 'roadAddress' ->> 'road')::INTEGER
        AS secondary_road,

    (road_address_location -> 'secondaryPoint'
        -> 'roadAddress' ->> 'roadSection')::INTEGER
        AS secondary_road_section,

    (road_address_location -> 'secondaryPoint'
        -> 'roadAddress' ->> 'distance')::INTEGER
        AS secondary_road_distance,

    road_address_location -> 'secondaryPoint'
        -> 'alertCLocation' ->> 'name'
        AS secondary_alert_location_name,

    (road_address_location -> 'secondaryPoint'
        -> 'alertCLocation' ->> 'locationCode')::INTEGER
        AS secondary_alert_location_code,

    (road_address_location -> 'secondaryPoint'
        -> 'alertCLocation' ->> 'distance')::INTEGER
        AS secondary_alert_location_distance,

    -- Preserve original nested data

    announcement -> 'locationOpenLr' AS location_open_lr,
    announcement -> 'earlyClosing' AS early_closing,

    fetched_at,
    kafka_timestamp,
    record_index,
    ingested_at

FROM location_data

WHERE row_number = 1
