{{ config(materialized='table') }}

SELECT
    data ->> 'typeCode' AS type_code,

    data ->> 'descriptionEn' AS description_en,

    data ->> 'descriptionFi' AS description_fi

FROM {{ source('raw', 'kafka_messages') }}

WHERE topic = 'traffic.location_types.reference.raw'