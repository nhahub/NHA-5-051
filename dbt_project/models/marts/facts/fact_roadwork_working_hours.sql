{{ config(materialized='table') }}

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

)

SELECT
    situation_id,
    version,
    announcement_index,

    phase_id,
    phase_index,
    working_hour_index,

    weekday,
    start_time,
    end_time,

    raw_message_id,
    fetched_at

FROM working_hours