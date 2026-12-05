{{ config(
    materialized='incremental',
    incremental_strategy='append'
) }}

SELECT
    raw_message_id,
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

{% if is_incremental() %}
WHERE raw_message_id > (
    SELECT COALESCE(MAX(raw_message_id), 0)
    FROM {{ this }}
)
{% endif %}