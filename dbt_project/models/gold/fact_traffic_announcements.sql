{{ config(materialized='table') }}

SELECT
    situation_id,
    version,

    feature_type,
    situation_type,
    traffic_announcement_type,

    release_time,
    version_time,
    data_updated_time,

    contact,

    geometry_type,
    geometry_coordinates,

    first_seen_at,
    last_seen_at,
    fetch_count

FROM {{ ref('traffic_announcements') }}