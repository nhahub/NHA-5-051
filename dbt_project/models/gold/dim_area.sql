
{{ config(materialized='table') }}

SELECT
    location_code AS area_key,

    name AS area_name,

    area_type,

    effective_date,

    geometry_type,

    geometry_coordinates

FROM {{ ref('traffic_area_geometries') }}