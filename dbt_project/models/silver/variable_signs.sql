{{ config(materialized='table') }}

WITH source_records AS (

    SELECT
        id AS raw_message_id,

        data ->> 'type' AS feature_type,

        data -> 'properties' ->> 'id' AS sign_id,

        data -> 'properties' ->> 'type' AS sign_type,

        data -> 'properties' ->> 'roadAddress' AS road_address,

        data -> 'properties' ->> 'direction' AS direction,

        data -> 'properties' ->> 'carriageway' AS carriageway,

        data -> 'properties' ->> 'displayValue' AS display_value,

        (data -> 'properties' ->> 'effectDate')::TIMESTAMPTZ
            AS effect_date,

        data -> 'properties' ->> 'reliability' AS reliability,

        COALESCE(text_rows.screen, 'nan') AS screen,

        COALESCE(text_rows.row_1_text, 'nan') AS row_1_text,

        COALESCE(text_rows.row_2_text, 'nan') AS row_2_text,

        data -> 'geometry' ->> 'type' AS geometry_type,

        data -> 'geometry' -> 'coordinates' AS coordinates,

        (data -> 'geometry' -> 'coordinates' ->> 0)::DOUBLE PRECISION
            AS longitude,

        (data -> 'geometry' -> 'coordinates' ->> 1)::DOUBLE PRECISION
            AS latitude,

        (source_metadata ->> 'collection_updated_at')::TIMESTAMPTZ
            AS data_updated_time,

        fetched_at

    FROM {{ source('raw', 'kafka_messages') }}

    LEFT JOIN LATERAL (

        SELECT
            MAX(value ->> 'screen') AS screen,

            MAX(value ->> 'text')
                FILTER (
                    WHERE (value ->> 'rowNumber')::INTEGER = 1
                ) AS row_1_text,

            MAX(value ->> 'text')
                FILTER (
                    WHERE (value ->> 'rowNumber')::INTEGER = 2
                ) AS row_2_text

        FROM jsonb_array_elements(
            COALESCE(
                data -> 'properties' -> 'textRows',
                '[]'::JSONB
            )
        ) AS rows(value)

    ) AS text_rows ON TRUE

    WHERE topic = 'variable.signs.raw'
),

deduplicated AS (

    SELECT
        *,

        ROW_NUMBER() OVER (
            PARTITION BY sign_id, data_updated_time
            ORDER BY fetched_at DESC, raw_message_id DESC
        ) AS row_number,

        MIN(fetched_at) OVER (
            PARTITION BY sign_id, data_updated_time
        ) AS first_seen_at,

        MAX(fetched_at) OVER (
            PARTITION BY sign_id, data_updated_time
        ) AS last_seen_at,

        COUNT(*) OVER (
            PARTITION BY sign_id, data_updated_time
        ) AS fetch_count

    FROM source_records
)

SELECT
    raw_message_id,
    feature_type,
    sign_id,
    sign_type,
    road_address,
    direction,
    carriageway,
    display_value,
    effect_date,
    reliability,
    screen,
    row_1_text,
    row_2_text,
    geometry_type,
    coordinates,
    longitude,
    latitude,
    data_updated_time,
    first_seen_at,
    last_seen_at,
    fetch_count

FROM deduplicated

WHERE row_number = 1