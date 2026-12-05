
{{ config(
    materialized='incremental',
    incremental_strategy='merge',
    unique_key=[
        'situation_id',
        'version',
        'announcement_index',
        'feature_index'
    ]
) }}

WITH feature_records AS (
    SELECT
        id AS raw_message_id,
        data -> 'properties' ->> 'situationId' AS situation_id,
        (data -> 'properties' ->> 'version')::INTEGER AS version,

        (announcement_ordinality - 1)::INTEGER AS announcement_index,
        (feature_ordinality - 1)::INTEGER AS feature_index,

        f.value AS feature,

        fetched_at,
        kafka_timestamp,
        record_index,
        ingested_at

    FROM {{ source('raw', 'kafka_messages') }}

    CROSS JOIN LATERAL jsonb_array_elements(
        data -> 'properties' -> 'announcements'
    ) WITH ORDINALITY AS a(value, announcement_ordinality)

    CROSS JOIN LATERAL jsonb_array_elements(
        COALESCE(a.value -> 'features', '[]'::JSONB)
    ) WITH ORDINALITY AS f(value, feature_ordinality)

    WHERE topic = 'traffic.announcements.raw'

    {% if is_incremental() %}
        AND id > (
            SELECT COALESCE(MAX(raw_message_id), 0)
            FROM {{ this }}
        )
    {% endif %}
),

deduplicated AS (
    SELECT
        *,
        ROW_NUMBER() OVER (
            PARTITION BY
                situation_id,
                version,
                announcement_index,
                feature_index
            ORDER BY
                fetched_at DESC,
                raw_message_id DESC
        ) AS row_number

    FROM feature_records
)

SELECT
    raw_message_id,
    situation_id,
    version,
    announcement_index,
    feature_index,

    feature ->> 'name' AS name,
    feature ->> 'description' AS description,

    fetched_at,
    kafka_timestamp,
    record_index,
    ingested_at

FROM deduplicated
WHERE row_number = 1
