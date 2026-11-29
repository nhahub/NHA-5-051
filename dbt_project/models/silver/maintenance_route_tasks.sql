{{ config(materialized='table') }}

SELECT
    r.maintenance_id,
    t.task AS task_id,
    (t.ordinality - 1)::INTEGER AS task_index

FROM {{ ref('maintenance_routes') }} r

CROSS JOIN LATERAL
    jsonb_array_elements_text(r.tasks)
    WITH ORDINALITY AS t(task, ordinality)