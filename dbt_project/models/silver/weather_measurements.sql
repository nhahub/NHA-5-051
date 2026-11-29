{{ config(materialized='table') }}

SELECT
    m.id AS raw_message_id,

    (m.data ->> 'id')::BIGINT AS station_id,

    sensor.sensor_index::INTEGER AS sensor_index,

    (sensor.sensor_data ->> 'id')::BIGINT AS sensor_id,

    sensor.sensor_data ->> 'name' AS sensor_name,

    sensor.sensor_data ->> 'shortName' AS short_name,

    sensor.sensor_data ->> 'unit' AS unit,

    (sensor.sensor_data ->> 'value')::NUMERIC AS value,

    (sensor.sensor_data ->> 'stationId')::BIGINT AS sensor_station_id,

    (sensor.sensor_data ->> 'measuredTime')::TIMESTAMPTZ
        AS measured_time,

    sensor.sensor_data ->> 'sensorValueDescriptionEn'
        AS sensor_value_description_en,

    sensor.sensor_data ->> 'sensorValueDescriptionFi'
        AS sensor_value_description_fi,

    m.fetched_at,
    m.kafka_timestamp,
    m.record_index,
    m.ingested_at

FROM {{ source('raw', 'kafka_messages') }} AS m

CROSS JOIN LATERAL jsonb_array_elements(
    CASE
        WHEN jsonb_typeof(m.data -> 'sensorValues') = 'array'
        THEN m.data -> 'sensorValues'
        ELSE '[]'::jsonb
    END
) WITH ORDINALITY AS sensor(sensor_data, sensor_index)

WHERE m.topic = 'weather.stations.data.raw'