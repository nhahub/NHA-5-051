
{{ config(materialized='table') }}

SELECT
    tms_number AS station_key,

    feature_id,

    name AS station_name,


    bearing,

    collection_status,

    longitude,
    latitude,
    elevation,

    geometry_type,

    data_updated_time

FROM {{ ref('tms_stations') }}