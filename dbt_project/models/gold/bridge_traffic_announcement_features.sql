{{
    config(materialized='table')
}}

WITH source AS (

    SELECT
        situation_id,
        version,
        announcement_index,
        feature_index,
        name

    FROM {{ ref('traffic_announcement_features') }}

),

-- Normalize Finnish announcement
normalized AS (

    SELECT
        *,
        LOWER(
            TRIM(
                REGEXP_REPLACE(name, '\s+', ' ', 'g')
            )
        ) AS normalized_name

    FROM source

),

-- Level 1: Phrase Matching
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

        LIMIT 1

    ) d ON TRUE

),

-- Level 2: Split announcements into words
word_tokens AS (

    SELECT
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

    CROSS JOIN LATERAL

        REGEXP_SPLIT_TO_TABLE(
            p.name,
            '\s+'
        ) WITH ORDINALITY AS t(token, ordinality)

    WHERE p.phrase_translation IS NULL

),

-- Match individual words
word_matching AS (

    SELECT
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
            WHEN d.english_translation IS NOT NULL
                THEN 1
            ELSE 0
        END AS is_translated

    FROM word_tokens t

    LEFT JOIN LATERAL (

        SELECT english_translation

        FROM {{ ref('gold_finnish_translation_dictionary') }}

        WHERE entry_type = 'WORD'
          AND normalized_finnish_text = t.normalized_token

        LIMIT 1

    ) d ON TRUE

),

-- Reconstruct translated announcement
word_translation AS (

    SELECT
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
        situation_id,
        version,
        announcement_index,
        feature_index

)

-- Final output
SELECT
    p.situation_id,
    p.version,
    p.announcement_index,
    p.feature_index,

    p.name,

    COALESCE(
        p.phrase_translation,
        w.translated_title,
        p.name
    ) AS announcement_title_en,

    CASE
        WHEN p.phrase_translation IS NOT NULL
            THEN 'PHRASE'

        WHEN COALESCE(w.translated_words, 0) = 0
            THEN 'UNTRANSLATED'

        WHEN w.translated_words < w.total_words
            THEN 'PARTIAL'

        ELSE 'WORD'
    END AS translation_status

FROM phrase_matching p

LEFT JOIN word_translation w
    ON p.situation_id = w.situation_id
    AND p.version = w.version
    AND p.announcement_index = w.announcement_index
    AND p.feature_index = w.feature_index