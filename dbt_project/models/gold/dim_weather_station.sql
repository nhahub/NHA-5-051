
{{ config(materialized='table') }}

SELECT
    id AS weather_station_key,

    name AS station_name,

    state,

    collection_status,

    data_updated_time

FROM {{ ref('weather_stations') }}