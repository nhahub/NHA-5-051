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

        NULLIF(TRIM(start_time), '')::TIME AS start_time,
        NULLIF(TRIM(end_time), '')::TIME AS end_time,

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