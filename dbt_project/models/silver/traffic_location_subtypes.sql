{{ config(materialized='table') }}

SELECT
    data ->> 'subtypeCode' AS subtype_code,

    data ->> 'descriptionEn' AS description_en,

    data ->> 'descriptionFi' AS description_fi

FROM {{ source('raw', 'kafka_messages') }}

WHERE topic = 'traffic.location_subtypes.reference.raw'