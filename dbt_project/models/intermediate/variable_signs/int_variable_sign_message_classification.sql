
{{ config(materialized='table') }}

WITH source_data AS (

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

),

text_rows AS (

    SELECT
        variable_sign_key,
        snapshot_date_key,
        data_updated_time,
        screen,
        1 AS row_number,
        row_1_text AS original_text

    FROM source_data

    UNION ALL

    SELECT
        variable_sign_key,
        snapshot_date_key,
        data_updated_time,
        screen,
        2 AS row_number,
        row_2_text AS original_text

    FROM source_data

),

dictionary_matched AS (

    SELECT
        s.*,
        d.main_category AS dictionary_main_category,
        d.subcategory AS dictionary_subcategory,
        d.english_translation

    FROM text_rows s

    LEFT JOIN {{ ref('variable_sign_message_dictionary') }} d
        ON s.original_text = d.original_text

),

classified AS (

    SELECT
        s.*,

        CASE
            -- Preserve the original TIE 4 ISKO context rule
            WHEN s.original_text = 'TIE 4 ISKO'
             AND EXISTS (
                SELECT 1
                FROM text_rows sibling
                WHERE sibling.variable_sign_key = s.variable_sign_key
                  AND sibling.data_updated_time = s.data_updated_time
                  AND sibling.screen = s.screen
                  AND sibling.original_text ~* 'ONNETTOMUUS'
             )
                THEN s.dictionary_main_category

            WHEN s.original_text = 'TIE 4 ISKO'
                THEN 'OTHER'

            -- Dictionary classification has priority
            WHEN s.dictionary_main_category IS NOT NULL
                THEN s.dictionary_main_category

            -- Road condition
            WHEN UPPER(TRIM(s.original_text)) = 'DÅLIGT VÄGLAG'
                THEN 'ROAD_CONDITION'

            -- Road temperature
            WHEN UPPER(TRIM(s.original_text)) ILIKE 'TIE %°C%'
                THEN 'ROAD_CONDITION'

            -- Air temperature
            WHEN UPPER(TRIM(s.original_text)) ILIKE 'ILMA %°C%'
                THEN 'WEATHER'

            -- Explicit wind speed
            WHEN UPPER(TRIM(s.original_text)) ILIKE 'TUULI %M/S%'
                THEN 'WEATHER'

            -- Numeric wind speed with wind context
            WHEN TRIM(s.original_text) ~ '^[0-9]+([.,][0-9]+)?[[:space:]]*m/s$'
             AND EXISTS (
                SELECT 1
                FROM text_rows sibling
                WHERE sibling.variable_sign_key = s.variable_sign_key
                  AND sibling.data_updated_time = s.data_updated_time
                  AND sibling.screen = s.screen
                  AND sibling.row_number <> s.row_number
                  AND sibling.original_text ILIKE '%VIND%'
             )
                THEN 'WEATHER'

            -- Traffic delay with sibling context
            WHEN LEFT(LOWER(TRIM(s.original_text)), 7) = '[tie_3]'
             AND EXISTS (
                SELECT 1
                FROM text_rows sibling
                WHERE sibling.variable_sign_key = s.variable_sign_key
                  AND sibling.data_updated_time = s.data_updated_time
                  AND sibling.screen = s.screen
                  AND sibling.row_number <> s.row_number
                  AND sibling.original_text ILIKE '%VIIVYTYS%'
             )
                THEN 'TRAFFIC'

            ELSE NULL
        END AS main_category,

        CASE
            -- Preserve the original TIE 4 ISKO context rule
            WHEN s.original_text = 'TIE 4 ISKO'
             AND EXISTS (
                SELECT 1
                FROM text_rows sibling
                WHERE sibling.variable_sign_key = s.variable_sign_key
                  AND sibling.data_updated_time = s.data_updated_time
                  AND sibling.screen = s.screen
                  AND sibling.original_text ~* 'ONNETTOMUUS'
             )
                THEN s.dictionary_subcategory

            WHEN s.original_text = 'TIE 4 ISKO'
                THEN 'UNCLASSIFIED'

            -- Dictionary classification has priority
            WHEN s.dictionary_main_category IS NOT NULL
                THEN s.dictionary_subcategory

            -- Road condition
            WHEN UPPER(TRIM(s.original_text)) = 'DÅLIGT VÄGLAG'
                THEN 'DRIVING_CONDITION'

            -- Road temperature
            WHEN UPPER(TRIM(s.original_text)) ILIKE 'TIE %°C%'
                THEN 'ROAD_TEMPERATURE'

            -- Air temperature
            WHEN UPPER(TRIM(s.original_text)) ILIKE 'ILMA %°C%'
                THEN 'AIR_TEMPERATURE'

            -- Explicit wind speed
            WHEN UPPER(TRIM(s.original_text)) ILIKE 'TUULI %M/S%'
                THEN 'WIND_SPEED'

            -- Numeric wind speed with wind context
            WHEN TRIM(s.original_text) ~ '^[0-9]+([.,][0-9]+)?[[:space:]]*m/s$'
             AND EXISTS (
                SELECT 1
                FROM text_rows sibling
                WHERE sibling.variable_sign_key = s.variable_sign_key
                  AND sibling.data_updated_time = s.data_updated_time
                  AND sibling.screen = s.screen
                  AND sibling.row_number <> s.row_number
                  AND sibling.original_text ILIKE '%VIND%'
             )
                THEN 'WIND_SPEED'

            -- Traffic delay
            WHEN LEFT(LOWER(TRIM(s.original_text)), 7) = '[tie_3]'
             AND EXISTS (
                SELECT 1
                FROM text_rows sibling
                WHERE sibling.variable_sign_key = s.variable_sign_key
                  AND sibling.data_updated_time = s.data_updated_time
                  AND sibling.screen = s.screen
                  AND sibling.row_number <> s.row_number
                  AND sibling.original_text ILIKE '%VIIVYTYS%'
             )
                THEN 'DELAY'

            ELSE NULL
        END AS subcategory,

        CASE
            WHEN s.original_text = 'TIE 4 ISKO'
                THEN 'CONTEXT_RULE'

            WHEN s.dictionary_main_category IS NOT NULL
                THEN 'DICTIONARY'

            WHEN UPPER(TRIM(s.original_text)) IN ('DÅLIGT VÄGLAG')
              OR UPPER(TRIM(s.original_text)) ILIKE 'TIE %°C%'
              OR UPPER(TRIM(s.original_text)) ILIKE 'ILMA %°C%'
              OR UPPER(TRIM(s.original_text)) ILIKE 'TUULI %M/S%'
                THEN 'PATTERN_RULE'

            WHEN TRIM(s.original_text) ~ '^[0-9]+([.,][0-9]+)?[[:space:]]*m/s$'
             AND EXISTS (
                SELECT 1
                FROM text_rows sibling
                WHERE sibling.variable_sign_key = s.variable_sign_key
                  AND sibling.data_updated_time = s.data_updated_time
                  AND sibling.screen = s.screen
                  AND sibling.row_number <> s.row_number
                  AND sibling.original_text ILIKE '%VIND%'
             )
                THEN 'CONTEXT_RULE'

            WHEN LEFT(LOWER(TRIM(s.original_text)), 7) = '[tie_3]'
             AND EXISTS (
                SELECT 1
                FROM text_rows sibling
                WHERE sibling.variable_sign_key = s.variable_sign_key
                  AND sibling.data_updated_time = s.data_updated_time
                  AND sibling.screen = s.screen
                  AND sibling.row_number <> s.row_number
                  AND sibling.original_text ILIKE '%VIIVYTYS%'
             )
                THEN 'CONTEXT_RULE'

            ELSE 'UNCLASSIFIED'
        END AS classification_method

    FROM dictionary_matched s

)

SELECT *
FROM classified
WHERE original_text IS NOT NULL
  AND LOWER(TRIM(original_text)) NOT IN ('nan', '')
