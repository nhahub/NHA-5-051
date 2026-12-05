
{{ config(
    materialized='incremental',
    incremental_strategy='append'
) }}

WITH feature_records AS (
    SELECT
        id AS raw_message_id,

        data -> 'properties' ->> 'situationId'
            AS situation_id,

        (data -> 'properties' ->> 'version')::INTEGER
            AS version,

        (announcement_ordinality - 1)::INTEGER
            AS announcement_index,

        (feature_ordinality - 1)::INTEGER
            AS feature_index,

        f.value AS feature,

        fetched_at,
        kafka_timestamp,
        record_index,
        ingested_at

    FROM {{ source('raw', 'kafka_messages') }}

    CROSS JOIN LATERAL jsonb_array_elements(
        data -> 'properties' -> 'announcements'
    ) WITH ORDINALITY AS a(announcement, announcement_ordinality)

    CROSS JOIN LATERAL jsonb_array_elements(
        COALESCE(
            announcement -> 'features',
            '[]'::JSONB
        )
    ) WITH ORDINALITY AS f(value, feature_ordinality)

    WHERE topic = 'traffic.roadworks.raw'

    {% if is_incremental() %}
        AND id > (
            SELECT COALESCE(MAX(raw_message_id), 0)
            FROM {{ this }}
        )
    {% endif %}
),

source_data AS (
    SELECT
        raw_message_id,
        situation_id,
        version,
        announcement_index,
        feature_index,

        feature ->> 'name' AS name,
        (feature ->> 'quantity')::NUMERIC AS quantity,
        feature ->> 'unit' AS unit,

        fetched_at,
        kafka_timestamp,
        record_index,
        ingested_at

    FROM feature_records
),

normalized AS (
    SELECT
        *,
        LOWER(
            TRIM(
                REGEXP_REPLACE(name, '\s+', ' ', 'g')
            )
        ) AS normalized_name

    FROM source_data
),

phrase_matching AS (
    SELECT
        s.*,
        d.english_translation AS phrase_translation

    FROM normalized s

    LEFT JOIN LATERAL (
        SELECT english_translation

        FROM {{ ref('gold_finnish_translation_dictionary') }}

        WHERE entry_type = 'PHRASE'
          AND normalized_finnish_text = s.normalized_name

        ORDER BY priority

        LIMIT 1
    ) d ON TRUE
),

word_tokens AS (
    SELECT
        p.raw_message_id,
        p.situation_id,
        p.version,
        p.announcement_index,
        p.feature_index,

        t.ordinality,

        LOWER(
            REGEXP_REPLACE(
                t.token,
                '[[:punct:]]',
                '',
                'g'
            )
        ) AS normalized_token,

        t.token AS original_token

    FROM phrase_matching p

    CROSS JOIN LATERAL REGEXP_SPLIT_TO_TABLE(
        p.name,
        '\s+'
    ) WITH ORDINALITY AS t(token, ordinality)

    WHERE p.phrase_translation IS NULL
),

word_matching AS (
    SELECT
        t.raw_message_id,
        t.situation_id,
        t.version,
        t.announcement_index,
        t.feature_index,
        t.ordinality,

        COALESCE(
            d.english_translation,
            t.original_token
        ) AS translated_token,

        CASE
            WHEN d.english_translation IS NOT NULL THEN 1
            ELSE 0
        END AS is_translated

    FROM word_tokens t

    LEFT JOIN LATERAL (
        SELECT english_translation

        FROM {{ ref('gold_finnish_translation_dictionary') }}

        WHERE entry_type = 'WORD'
          AND normalized_finnish_text = t.normalized_token

        ORDER BY priority

        LIMIT 1
    ) d ON TRUE
),

word_translation AS (
    SELECT
        raw_message_id,
        situation_id,
        version,
        announcement_index,
        feature_index,

        STRING_AGG(
            translated_token,
            ' ' ORDER BY ordinality
        ) AS translated_title,

        SUM(is_translated) AS translated_words,
        COUNT(*) AS total_words

    FROM word_matching

    GROUP BY
        raw_message_id,
        situation_id,
        version,
        announcement_index,
        feature_index
)

SELECT
    p.raw_message_id,
    p.situation_id,
    p.version,
    p.announcement_index,
    p.feature_index,

    p.name,
    p.quantity,
    p.unit,

    COALESCE(
        p.phrase_translation,
        w.translated_title,
        p.name
    ) AS feature_name_en,

    CASE
        WHEN p.phrase_translation IS NOT NULL
            THEN 'PHRASE'

        WHEN COALESCE(w.translated_words, 0) = 0
            THEN 'UNTRANSLATED'

        WHEN w.translated_words < w.total_words
            THEN 'PARTIAL'

        ELSE 'WORD'
    END AS translation_status,

    p.fetched_at,
    p.kafka_timestamp,
    p.record_index,
    p.ingested_at

FROM phrase_matching p

LEFT JOIN word_translation w
    ON p.raw_message_id = w.raw_message_id
    AND p.situation_id = w.situation_id
    AND p.version = w.version
    AND p.announcement_index = w.announcement_index
    AND p.feature_index = w.feature_index
