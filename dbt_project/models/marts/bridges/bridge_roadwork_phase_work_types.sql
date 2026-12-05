{{ config(materialized='table') }}

WITH latest_work_types AS (
    SELECT
        *,
        ROW_NUMBER() OVER (
            PARTITION BY
                situation_id,
                version,
                announcement_index,
                phase_index,
                work_type_index
            ORDER BY
                fetched_at DESC,
                raw_message_id DESC
        ) AS rn
    FROM {{ ref('roadwork_work_types') }}
),

current_work_types AS (
    SELECT *
    FROM latest_work_types
    WHERE rn = 1
)

SELECT
    wt.situation_id,
    wt.version,
    wt.announcement_index,
    wt.phase_index,
    wt.work_type_index,

    wt.work_type,
    wt.description AS description_fi,
    tr.description_en,

    wt.raw_message_id,
    wt.fetched_at

FROM current_work_types AS wt

LEFT JOIN {{ ref('roadwork_work_type_translations') }} AS tr
    ON LOWER(TRIM(wt.work_type))
       = LOWER(TRIM(tr.work_type))

    AND LOWER(TRIM(COALESCE(wt.description, '')))
        = LOWER(TRIM(COALESCE(tr.description_fi, '')))

WHERE wt.rn = 1