{{ config(materialized='table') }}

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

FROM {{ ref('roadwork_work_types') }} AS wt

LEFT JOIN {{ ref('roadwork_work_type_translations') }} AS tr
    ON LOWER(TRIM(wt.work_type))
       = LOWER(TRIM(tr.work_type))

    AND LOWER(TRIM(COALESCE(wt.description, '')))
        = LOWER(TRIM(COALESCE(tr.description_fi, '')))