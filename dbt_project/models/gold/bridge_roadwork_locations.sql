
{{ config(materialized='table') }}

WITH announcement_points AS (

    SELECT
        situation_id,
        version,
        announcement_index,
        'primary' AS point_type,
        location_details
            -> 'roadAddressLocation'
            -> 'primaryPoint' AS point

    FROM {{ ref('roadwork_announcements') }}

    WHERE location_details
        -> 'roadAddressLocation'
        -> 'primaryPoint' IS NOT NULL

    UNION ALL

    SELECT
        situation_id,
        version,
        announcement_index,
        'secondary' AS point_type,
        location_details
            -> 'roadAddressLocation'
            -> 'secondaryPoint' AS point

    FROM {{ ref('roadwork_announcements') }}

    WHERE location_details
        -> 'roadAddressLocation'
        -> 'secondaryPoint' IS NOT NULL

)

SELECT
    p.situation_id,
    p.version,
    p.announcement_index,
    p.point_type,

    (p.point -> 'alertCLocation' ->> 'locationCode')::BIGINT
        AS location_code,

    p.point -> 'alertCLocation' ->> 'name'
        AS location_name,

    (p.point -> 'roadAddress' ->> 'road')::INTEGER
        AS road_number,

    (p.point -> 'roadAddress' ->> 'roadSection')::INTEGER
        AS road_section,

    (p.point -> 'roadAddress' ->> 'distance')::NUMERIC
        AS road_distance,

    p.point ->> 'roadName' AS road_name,
    p.point ->> 'municipality' AS municipality,
    p.point ->> 'province' AS province,
    p.point ->> 'country' AS country,

    (p.point -> 'alertCLocation' ->> 'distance')::NUMERIC
        AS alertc_distance,

    l.longitude,
    l.latitude

FROM announcement_points p

LEFT JOIN {{ ref('traffic_locations') }} l
    ON (p.point -> 'alertCLocation' ->> 'locationCode')::BIGINT
       = l.location_code
