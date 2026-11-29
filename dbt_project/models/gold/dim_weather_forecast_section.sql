{{ config(materialized='table') }}

SELECT
    forecast_section_id AS forecast_section_key,
    feature_type,
    geometry_type,
    coordinates,
    length,
    link_ids,
    road_number,
    description,
    road_segments,
    road_section_number,
    data_updated_time,
    collection_updated_time
FROM {{ ref('weather_forecast_sections') }}