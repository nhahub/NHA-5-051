
{{ config(
    materialized='incremental',
    incremental_strategy='merge',
    unique_key=['station_id', 'sensor_id']
) }}

WITH source_messages AS (

    {% if is_incremental() %}

        SELECT
            m.*

        FROM {{ source('raw', 'kafka_messages') }} AS m

        WHERE m.topic = 'weather.stations.data.raw'

          AND m.id > (
              SELECT COALESCE(MAX(raw_message_id), 0)
              FROM {{ this }}
          )

    {% else %}

        SELECT DISTINCT ON (
            (m.data ->> 'id')::BIGINT
        )
            m.*

        FROM {{ source('raw', 'kafka_messages') }} AS m

        WHERE m.topic = 'weather.stations.data.raw'

        ORDER BY
            (m.data ->> 'id')::BIGINT,
            m.id DESC

    {% endif %}

),

measurements AS (

    SELECT
        m.id AS raw_message_id,

        (m.data ->> 'id')::BIGINT AS station_id,

        sensor.sensor_index::INTEGER AS sensor_index,

        (sensor.sensor_data ->> 'id')::BIGINT AS sensor_id,

        sensor.sensor_data ->> 'name' AS sensor_name,

        sensor.sensor_data ->> 'shortName' AS short_name,

        sensor.sensor_data ->> 'unit' AS unit,

        (sensor.sensor_data ->> 'value')::NUMERIC AS value,

        (sensor.sensor_data ->> 'stationId')::BIGINT
            AS sensor_station_id,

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

    FROM source_messages AS m

    CROSS JOIN LATERAL jsonb_array_elements(
        CASE
            WHEN jsonb_typeof(m.data -> 'sensorValues') = 'array'
            THEN m.data -> 'sensorValues'
            ELSE '[]'::JSONB
        END
    ) WITH ORDINALITY AS sensor(sensor_data, sensor_index)

),

ranked_measurements AS (

    SELECT
        *,

        ROW_NUMBER() OVER (
            PARTITION BY station_id, sensor_id
            ORDER BY
                measured_time DESC NULLS LAST,
                raw_message_id DESC
        ) AS row_num

    FROM measurements

),

latest_measurements AS (

    SELECT *
    FROM ranked_measurements
    WHERE row_num = 1

),

{% if is_incremental() %}

eligible_measurements AS (

    SELECT
        source.*

    FROM latest_measurements AS source

    WHERE source.measured_time IS NOT NULL

      AND NOT EXISTS (

          SELECT 1

          FROM {{ this }} AS existing

          WHERE existing.station_id = source.station_id
            AND existing.sensor_id = source.sensor_id

            AND (
                existing.measured_time > source.measured_time

                OR (
                    existing.measured_time = source.measured_time
                    AND existing.raw_message_id >= source.raw_message_id
                )
            )
      )

)

{% else %}

eligible_measurements AS (

    SELECT *
    FROM latest_measurements
    WHERE measured_time IS NOT NULL

)

{% endif %}

SELECT
    raw_message_id,
    station_id,
    sensor_index,
    sensor_id,
    sensor_name,
    short_name,
    unit,
    value,
    sensor_station_id,
    measured_time,
    sensor_value_description_en,
    sensor_value_description_fi,
    fetched_at,
    kafka_timestamp,
    record_index,
    ingested_at

FROM eligible_measurements
