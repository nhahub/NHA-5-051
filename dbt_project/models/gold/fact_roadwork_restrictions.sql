{{ config(materialized='table') }}

WITH restrictions AS (

    SELECT
        raw_message_id,

        situation_id,
        version,
        announcement_index,
        phase_id,
        phase_index,
        restriction_index,

        restriction_type,

        NULLIF(TRIM(quantity), '')::NUMERIC AS quantity,

        unit,
        
        fetched_at

    FROM {{ ref('roadwork_restrictions') }}

)

SELECT
    r.situation_id,
    r.version,
    r.announcement_index,
    r.phase_id,
    r.phase_index,
    r.restriction_index,

    r.restriction_type,

    d.restriction_name,
    d.unit AS standard_unit,

    r.quantity,
    

    r.raw_message_id,
    r.fetched_at

FROM restrictions r

LEFT JOIN {{ ref('dim_roadwork_restriction') }} d
    ON r.restriction_type = d.restriction_type