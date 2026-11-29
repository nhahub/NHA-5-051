{{ config(materialized='table') }}

SELECT
    data ->> 'code' AS code,

    data ->> 'description' AS description,

    data ->> 'descriptionEn' AS description_en,

    (source_metadata ->> 'dataUpdatedTime')::TIMESTAMPTZ
        AS data_updated_time

FROM {{ source('raw', 'kafka_messages') }}

WHERE topic = 'variable.signs.code_descriptions.reference.raw'