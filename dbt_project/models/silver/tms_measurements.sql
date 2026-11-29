{{ config(materialized='table') }}

WITH sensor_attributes AS (

    SELECT
        m.id AS raw_message_id,
        m.fetched_at,
        m.kafka_timestamp,
        m.record_index,
        m.ingested_at,

        (m.data ->> 'id')::BIGINT AS station_id,
        (m.data ->> 'tmsNumber')::BIGINT AS tms_number,

        (regexp_match(
            e.key,
            '^sensorValues_([0-9]+)_'
        ))[1]::INTEGER AS sensor_index,

        regexp_replace(
            e.key,
            '^sensorValues_[0-9]+_',
            ''
        ) AS attribute_name,

        e.value #>> '{}' AS attribute_value

    FROM {{ source('raw', 'kafka_messages') }} m

    CROSS JOIN LATERAL jsonb_each(m.data) AS e(key, value)

    WHERE m.topic = 'tms.stations.data.raw'
      AND e.key ~ '^sensorValues_[0-9]+_'

),

measurements AS (

    SELECT
        raw_message_id,
        station_id,
        tms_number,
        sensor_index,

        MAX(attribute_value)
            FILTER (WHERE attribute_name = 'id')::BIGINT
            AS sensor_id,

        MAX(attribute_value)
            FILTER (WHERE attribute_name = 'name')
            AS sensor_name,

        MAX(attribute_value)
            FILTER (WHERE attribute_name = 'shortName')
            AS short_name,

        MAX(attribute_value)
            FILTER (WHERE attribute_name = 'unit')
            AS unit,

        MAX(attribute_value)
            FILTER (WHERE attribute_name = 'value')::NUMERIC
            AS value,

        MAX(attribute_value)
            FILTER (WHERE attribute_name = 'measuredTime')::TIMESTAMPTZ
            AS measured_time,

        MAX(attribute_value)
            FILTER (WHERE attribute_name = 'timeWindowStart')::TIMESTAMPTZ
            AS time_window_start,

        MAX(attribute_value)
            FILTER (WHERE attribute_name = 'timeWindowEnd')::TIMESTAMPTZ
            AS time_window_end,

        fetched_at,
        kafka_timestamp,
        record_index,
        ingested_at

    FROM sensor_attributes

    GROUP BY
        raw_message_id,
        station_id,
        tms_number,
        sensor_index,
        fetched_at,
        kafka_timestamp,
        record_index,
        ingested_at

)

SELECT *
FROM measurements