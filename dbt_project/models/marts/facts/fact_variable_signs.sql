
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

    sign_type,

    CASE
        WHEN sign_type IN ('WARNING', 'INFORMATION')
         AND NULLIF(TRIM(display_value), '') IS NOT NULL
            THEN TRIM(display_value)
        ELSE NULL
    END AS sign_code_key,

    CASE
        WHEN sign_type = 'SPEEDLIMIT'
         AND TRIM(display_value) ~ '^[0-9]+$'
            THEN TRIM(display_value)::INTEGER
        ELSE NULL
    END AS speed_limit,

    CASE
        WHEN sign_type = 'WARNING'
         AND NULLIF(TRIM(display_value), '') IS NOT NULL
            THEN TRUE
        ELSE FALSE
    END AS has_warning,

    effect_date,
    reliability,

    raw_message_id,
    first_seen_at,
    last_seen_at,
    fetch_count

FROM {{ ref('variable_signs') }}