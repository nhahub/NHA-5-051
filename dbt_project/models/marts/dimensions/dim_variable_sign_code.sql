{{ config(materialized='table') }}

WITH ranked_codes AS (

    SELECT
        code,
        description,
        description_en,
        data_updated_time,

        ROW_NUMBER() OVER (
            PARTITION BY code
            ORDER BY data_updated_time DESC NULLS LAST
        ) AS row_num

    FROM {{ ref('variable_sign_codes') }}

)

SELECT
    code AS sign_code_key,
    description AS finnish_name,
    description_en AS english_name,
    data_updated_time

FROM ranked_codes

WHERE row_num = 1