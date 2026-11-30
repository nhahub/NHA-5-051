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

    WHERE row_1_text IS NOT NULL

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

classified AS (

    SELECT
        s.*,
        d.english_translation,

        CASE
            WHEN s.original_text = 'TIE 4 ISKO'
             AND EXISTS (
                SELECT 1
                FROM text_rows sibling
                WHERE sibling.variable_sign_key = s.variable_sign_key
                  AND sibling.data_updated_time = s.data_updated_time
                  AND sibling.screen = s.screen
                  AND sibling.original_text ~* 'ONNETTOMUUS'
             )
                THEN d.main_category

            WHEN s.original_text = 'TIE 4 ISKO'
                THEN 'OTHER'

            ELSE d.main_category
        END AS main_category,

        CASE
            WHEN s.original_text = 'TIE 4 ISKO'
             AND EXISTS (
                SELECT 1
                FROM text_rows sibling
                WHERE sibling.variable_sign_key = s.variable_sign_key
                  AND sibling.data_updated_time = s.data_updated_time
                  AND sibling.screen = s.screen
                  AND sibling.original_text ~* 'ONNETTOMUUS'
             )
                THEN d.subcategory

            WHEN s.original_text = 'TIE 4 ISKO'
                THEN 'UNCLASSIFIED'

            ELSE d.subcategory
        END AS subcategory,

        CASE
            WHEN s.original_text = 'TIE 4 ISKO'
                THEN 'CONTEXT_RULE'
            ELSE 'DICTIONARY'
        END AS classification_method

    FROM text_rows s

    LEFT JOIN {{ ref('variable_sign_message_dictionary') }} d
        ON s.original_text = d.original_text

)

SELECT *
FROM classified
WHERE original_text IS NOT NULL