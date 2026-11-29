{{ config(materialized='table') }}

SELECT
    id AS maintenance_task_key,
    name_en,
    name_fi,
    name_sv,
    data_updated_time
FROM {{ ref('maintenance_tasks') }}