
{{ config(materialized='table') }}

SELECT
    data ->> 'id' AS id,

    data ->> 'nameEn' AS name_en,

    data ->> 'nameFi' AS name_fi,

    data ->> 'nameSv' AS name_sv,

    (data ->> 'dataUpdatedTime')::TIMESTAMPTZ AS data_updated_time

FROM {{ source('raw', 'kafka_messages') }}

WHERE topic = 'maintenance.tasks.reference.raw'
