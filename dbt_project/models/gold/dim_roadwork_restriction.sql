{{ config(materialized='table') }}

SELECT DISTINCT
    restriction_type,
    restriction_name,
    unit

FROM {{ ref('roadwork_restrictions') }}