{{ config(materialized='table') }}

WITH latest_routes AS (

    SELECT
        maintenance_id,
        tasks,

        ROW_NUMBER() OVER (
            PARTITION BY maintenance_id
            ORDER BY fetched_at DESC, raw_message_id DESC
        ) AS rn

    FROM {{ ref('maintenance_routes') }}

),

current_routes AS (

    SELECT
        maintenance_id,
        tasks
    FROM latest_routes
    WHERE rn = 1

)

SELECT
    r.maintenance_id,
    t.task AS task_id,
    (t.ordinality - 1)::INTEGER AS task_index

FROM current_routes r

CROSS JOIN LATERAL
    jsonb_array_elements_text(r.tasks)
    WITH ORDINALITY AS t(task, ordinality)