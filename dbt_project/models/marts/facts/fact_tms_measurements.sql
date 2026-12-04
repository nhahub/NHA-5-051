{{ config(
    materialized='incremental',
    incremental_strategy='append'
) }}

WITH measurements AS (
    SELECT
        m.*,
        (
            EXTRACT(YEAR FROM m.measured_time AT TIME ZONE 'Europe/Helsinki') * 10000
            +
            EXTRACT(MONTH FROM m.measured_time AT TIME ZONE 'Europe/Helsinki') * 100
            +
            EXTRACT(DAY FROM m.measured_time AT TIME ZONE 'Europe/Helsinki')
        )::INTEGER AS date_key
    FROM {{ ref('tms_measurements') }} AS m
    {% if is_incremental() %}
    WHERE m.raw_message_id > (
        SELECT COALESCE(MAX(raw_message_id), 0)
        FROM {{ this }}
    )
    {% endif %}
)

SELECT
    -- Dimension Keys
    m.date_key,
    st.station_key,
    se.sensor_key,

    -- Source Natural Key
    m.tms_number,

    -- Measurement Timestamps
    m.measured_time,
    m.time_window_start,
    m.time_window_end,

    -- Measure
    m.value,

    -- Data Lineage
    m.raw_message_id,
    m.fetched_at

FROM measurements AS m
LEFT JOIN {{ ref('dim_station') }} AS st
    ON m.tms_number = st.station_key
LEFT JOIN {{ ref('dim_tms_sensor') }} AS se
    ON m.sensor_id = se.sensor_key