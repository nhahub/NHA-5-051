{{ config(materialized='table') }}

SELECT
    sign_id AS variable_sign_key,

    (
        TO_CHAR(
            data_updated_time AT TIME ZONE 'Europe/Helsinki',
            'YYYYMMDD'
        )
    )::INTEGER AS snapshot_date_key,

    data_updated_time,

    screen,
    row_1_text,
    row_2_text

FROM {{ ref('variable_signs') }}

WHERE
    row_1_text IS NOT NULL
    OR row_2_text IS NOT NULL