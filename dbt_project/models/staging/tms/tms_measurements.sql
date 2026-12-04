{{ config(
    materialized='incremental',
    incremental_strategy='append'
) }}

WITH measurements AS (

    SELECT
        m.id AS raw_message_id,
        m.fetched_at,
        m.kafka_timestamp,
        m.record_index,
        m.ingested_at,

        (m.data ->> 'id')::BIGINT AS station_id,
        (m.data ->> 'tmsNumber')::BIGINT AS tms_number,

        sensor.ordinality::INTEGER AS sensor_index,

        (sensor.value ->> 'id')::BIGINT AS sensor_id,

        sensor.value ->> 'name' AS sensor_name,
        sensor.value ->> 'shortName' AS short_name,
        sensor.value ->> 'unit' AS unit,

        (sensor.value ->> 'value')::NUMERIC AS value,

        (sensor.value ->> 'measuredTime')::TIMESTAMPTZ
            AS measured_time,

        (sensor.value ->> 'timeWindowStart')::TIMESTAMPTZ
            AS time_window_start,

        (sensor.value ->> 'timeWindowEnd')::TIMESTAMPTZ
            AS time_window_end

    FROM {{ source('raw', 'kafka_messages') }} m

    CROSS JOIN LATERAL jsonb_array_elements(
        CASE
            WHEN jsonb_typeof(m.data -> 'sensorValues') = 'array'
            THEN m.data -> 'sensorValues'
            ELSE '[]'::JSONB
        END
    ) WITH ORDINALITY AS sensor(value, ordinality)

   WHERE m.topic = 'tms.stations.data.raw'

{% if is_incremental() %}
    AND m.id > (
        SELECT COALESCE(MAX(raw_message_id), 0)
        FROM {{ this }}
    )
{% endif %}

)

SELECT *
FROM measurements