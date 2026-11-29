{{ config(materialized='table') }}

SELECT
    maintenance_id,
    task_id
FROM {{ ref('maintenance_route_tasks') }}