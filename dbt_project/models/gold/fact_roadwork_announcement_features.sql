{{ config(materialized='table') }}

SELECT
    situation_id,
    version,
    announcement_index,
    feature_index,
    name,
    quantity,
    unit,
    announcement_title_en,
    translation_status

FROM {{ ref('roadwork_announcement_features') }}