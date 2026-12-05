
{{ config(
    materialized='incremental',
    incremental_strategy='append'
) }}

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

        quantity,

        unit,

        fetched_at

    FROM {{ ref('roadwork_restrictions') }}

    {% if is_incremental() %}
        WHERE raw_message_id > (
            SELECT COALESCE(MAX(raw_message_id), 0)
            FROM {{ this }}
        )
    {% endif %}

)

SELECT
    r.raw_message_id,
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

    r.fetched_at

FROM restrictions r

LEFT JOIN {{ ref('dim_roadwork_restriction') }} d
    ON r.restriction_type = d.restriction_type
