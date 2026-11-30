{{ config(materialized='table') }}

SELECT
    situation_id,
    version,
    announcement_index,

    language,
    title,
    sender,
    additional_information,
    comment,

    start_time,
    end_time,

    location_country_code,
    location_description,
    location_table_number,
    location_table_version,

    road_direction,

    primary_country,
    primary_province,
    primary_municipality,
    primary_road,
    primary_road_section,
    primary_road_distance,
    primary_alert_location_name,
    primary_alert_location_code,
    primary_alert_location_distance,

    secondary_country,
    secondary_province,
    secondary_municipality,
    secondary_road,
    secondary_road_section,
    secondary_road_distance,
    secondary_alert_location_name,
    secondary_alert_location_code,
    secondary_alert_location_distance,

    location_open_lr,
    early_closing

FROM {{ ref('traffic_announcement_details') }}