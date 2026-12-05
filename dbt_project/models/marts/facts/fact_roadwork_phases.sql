
{{ config(
    materialized='incremental',
    incremental_strategy='append'
) }}

WITH phases AS (

    SELECT *
    FROM {{ ref('roadwork_phases') }}

    {% if is_incremental() %}
        WHERE raw_message_id > (
            SELECT COALESCE(MAX(raw_message_id), 0)
            FROM {{ this }}
        )
    {% endif %}

),

announcements AS (

    SELECT
        raw_message_id,
        situation_id,
        version,
        announcement_index,

        title,
        additional_information,
        sender,

        announcement_start_time,
        announcement_end_time

    FROM {{ ref('roadwork_announcements') }}

),

roadworks_geometry AS (

    SELECT
        raw_message_id,
        situation_id,
        version,
        geometry_type,
        geometry_coordinates

    FROM {{ ref('traffic_roadworks') }}

),

joined AS (

    SELECT
        -- Grain
        p.raw_message_id,
        p.situation_id,
        p.version,
        p.announcement_index,
        p.phase_index,

        -- Phase attributes
        p.phase_id,
        p.severity,
        p.restrictions_liftable,

        -- Phase timing
        p.start_time,
        p.end_time,

        -- Announcement timing
        a.announcement_start_time,
        a.announcement_end_time,

        -- Phase location
        p.location_description,
        p.location_country_code,
        p.location_table_number,
        p.location_table_version,
        p.location_details,
        p.road_direction,

        -- Roadworks geometry
        rg.geometry_type,
        rg.geometry_coordinates,

        -- Announcement details
        a.title AS announcement_title,
        a.additional_information AS announcement_additional_information,
        a.sender AS announcement_sender,

        -- Lineage
        p.fetched_at

    FROM phases p

    LEFT JOIN announcements a
        ON  p.raw_message_id = a.raw_message_id
        AND p.situation_id = a.situation_id
        AND p.version = a.version
        AND p.announcement_index = a.announcement_index

    LEFT JOIN roadworks_geometry rg
        ON  p.raw_message_id = rg.raw_message_id
        AND p.situation_id = rg.situation_id
        AND p.version = rg.version

)

SELECT
    *,

    -- Phase date keys
    (
        TO_CHAR(
            start_time AT TIME ZONE 'Europe/Helsinki',
            'YYYYMMDD'
        )
    )::INTEGER AS phase_start_date_key,

    (
        TO_CHAR(
            end_time AT TIME ZONE 'Europe/Helsinki',
            'YYYYMMDD'
        )
    )::INTEGER AS phase_end_date_key,

    -- Announcement date keys
    (
        TO_CHAR(
            announcement_start_time AT TIME ZONE 'Europe/Helsinki',
            'YYYYMMDD'
        )
    )::INTEGER AS announcement_start_date_key,

    (
        TO_CHAR(
            announcement_end_time AT TIME ZONE 'Europe/Helsinki',
            'YYYYMMDD'
        )
    )::INTEGER AS announcement_end_date_key

FROM joined
