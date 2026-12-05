{{ config(
    materialized='incremental',
    incremental_strategy='append'
) }}

WITH working_hours AS (

    SELECT
        raw_message_id,

        situation_id,
        version,
        announcement_index,

        phase_id,
        phase_index,
        working_hour_index,

        weekday,

        start_time,
        end_time,

        fetched_at

    FROM {{ ref('roadwork_working_hours') }}

    {% if is_incremental() %}
        WHERE raw_message_id > (
            SELECT COALESCE(MAX(raw_message_id), 0)
            FROM {{ this }}
        )
    {% endif %}

)

SELECT
    raw_message_id,

    situation_id,
    version,
    announcement_index,

    phase_id,
    phase_index,
    working_hour_index,

    weekday,
    start_time,
    end_time,

    fetched_at

FROM working_hours