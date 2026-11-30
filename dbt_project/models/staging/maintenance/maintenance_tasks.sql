{{ config(materialized='table') }}

SELECT
    data ->> 'id' AS id,

    data ->> 'name_en' AS name_en,

    data ->> 'name_fi' AS name_fi,

    data ->> 'name_sv' AS name_sv,

    (data ->> 'data_updated_time')::TIMESTAMPTZ AS data_updated_time

FROM {{ source('raw', 'kafka_messages') }}

WHERE topic = 'maintenance.tasks.reference.raw'