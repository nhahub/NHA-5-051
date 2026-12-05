{{ config(
    materialized='incremental',
    incremental_strategy='append'
) }}

WITH maintenance AS (

    SELECT
        m.*,

        (
            EXTRACT(YEAR FROM m.task_time AT TIME ZONE 'Europe/Helsinki') * 10000
            +
            EXTRACT(MONTH FROM m.task_time AT TIME ZONE 'Europe/Helsinki') * 100
            +
            EXTRACT(DAY FROM m.task_time AT TIME ZONE 'Europe/Helsinki')
        )::INTEGER AS date_key,

        (
            EXTRACT(YEAR FROM m.created_time AT TIME ZONE 'Europe/Helsinki') * 10000
            +
            EXTRACT(MONTH FROM m.created_time AT TIME ZONE 'Europe/Helsinki') * 100
            +
            EXTRACT(DAY FROM m.created_time AT TIME ZONE 'Europe/Helsinki')
        )::INTEGER AS created_date_key

    FROM {{ ref('maintenance_routes') }} AS m

    {% if is_incremental() %}

        WHERE m.raw_message_id > (
            SELECT COALESCE(MAX(raw_message_id), 0)
            FROM {{ this }}
        )

    {% endif %}

)

SELECT
    m.maintenance_id,

    m.date_key,
    m.created_date_key,

    m.task_time,
    m.created_time,

    m.longitude,
    m.latitude,
    m.altitude,
    m.direction,

    m.domain,
    m.source,
    m.geometry_type,

    m.raw_message_id,

    m.first_seen_at,
    m.last_seen_at,
    m.fetch_count

FROM maintenance AS m