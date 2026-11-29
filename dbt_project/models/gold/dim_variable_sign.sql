{{ config(materialized='table') }}

WITH ranked_signs AS (

    SELECT
        sign_id,
        sign_type,
        road_address,
        direction,
        carriageway,
        geometry_type,
        coordinates,
        longitude,
        latitude,
        data_updated_time,

        ROW_NUMBER() OVER (
            PARTITION BY sign_id
            ORDER BY
                data_updated_time DESC NULLS LAST,
                raw_message_id DESC
        ) AS row_num

    FROM {{ ref('variable_signs') }}

)

SELECT
    sign_id AS variable_sign_key,
    sign_type,
    road_address,
    direction,
    carriageway,
    geometry_type,
    coordinates,
    longitude,
    latitude,
    data_updated_time

FROM ranked_signs
WHERE row_num = 1