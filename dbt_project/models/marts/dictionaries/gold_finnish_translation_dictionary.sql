{{
    config(
        materialized='table',
        schema='gold',
        alias='finnish_translation_dictionary'
    )
}}

WITH source AS (

    SELECT *
    FROM {{ ref('finnish_traffic_announcement_dictionary') }}

),

cleaned AS (

    SELECT
        UPPER(TRIM(entry_type)) AS entry_type,

        TRIM(finnish_text) AS finnish_text,

        LOWER(
            TRIM(
                REGEXP_REPLACE(
                    finnish_text,
                    '\s+',
                    ' ',
                    'g'
                )
            )
        ) AS normalized_finnish_text,

        TRIM(english_translation) AS english_translation,

        priority,

        UPPER(TRIM(match_rule)) AS match_rule,

        UPPER(TRIM(review_status)) AS review_status,

        notes

    FROM source

)

SELECT *
FROM cleaned