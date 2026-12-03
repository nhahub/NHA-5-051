{{ config(materialized='table') }}

SELECT
    situation_id,
    version,
    announcement_index,
    feature_index,
    name,
    quantity,
    unit,
    feature_name_en,
    translation_status
FROM {{ ref('roadwork_announcement_features') }}