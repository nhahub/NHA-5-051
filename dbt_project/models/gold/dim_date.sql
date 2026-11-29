{{ config(materialized='table') }}

WITH all_dates AS (

    -- TMS Measurements
    SELECT
        (measured_time AT TIME ZONE 'Europe/Helsinki')::DATE AS date_value
    FROM {{ ref('tms_measurements') }}

    UNION ALL

    SELECT
        (time_window_start AT TIME ZONE 'Europe/Helsinki')::DATE
    FROM {{ ref('tms_measurements') }}

    UNION ALL

    SELECT
        (time_window_end AT TIME ZONE 'Europe/Helsinki')::DATE
    FROM {{ ref('tms_measurements') }}

    -- Weather Measurements
    UNION ALL

    SELECT
        (measured_time AT TIME ZONE 'Europe/Helsinki')::DATE
    FROM {{ ref('weather_measurements') }}

    -- Weather Forecasts
    UNION ALL

    SELECT
        (forecast_time::TIMESTAMPTZ AT TIME ZONE 'Europe/Helsinki')::DATE
    FROM {{ ref('weather_forecasts_data') }}
    WHERE forecast_time IS NOT NULL

    UNION ALL

    SELECT
        (snapshot_time AT TIME ZONE 'Europe/Helsinki')::DATE
    FROM {{ ref('weather_forecasts_data') }}

    UNION ALL

    SELECT
        (forecast_updated_time AT TIME ZONE 'Europe/Helsinki')::DATE
    FROM {{ ref('weather_forecasts_data') }}

    UNION ALL

    SELECT
        (section_updated_time AT TIME ZONE 'Europe/Helsinki')::DATE
    FROM {{ ref('weather_forecasts_data') }}

    -- Maintenance
    UNION ALL

    SELECT
        (task_time AT TIME ZONE 'Europe/Helsinki')::DATE
    FROM {{ ref('maintenance_routes') }}

    UNION ALL

    SELECT
        (created_time AT TIME ZONE 'Europe/Helsinki')::DATE
    FROM {{ ref('maintenance_routes') }}

    -- Traffic Roadworks
    UNION ALL

    SELECT
        (release_time AT TIME ZONE 'Europe/Helsinki')::DATE
    FROM {{ ref('traffic_roadworks') }}

    UNION ALL

    SELECT
        (version_time AT TIME ZONE 'Europe/Helsinki')::DATE
    FROM {{ ref('traffic_roadworks') }}

    UNION ALL

    SELECT
        (data_updated_time AT TIME ZONE 'Europe/Helsinki')::DATE
    FROM {{ ref('traffic_roadworks') }}

    -- Roadwork Announcements
    UNION ALL

    SELECT
        (announcement_start_time AT TIME ZONE 'Europe/Helsinki')::DATE
    FROM {{ ref('roadwork_announcements') }}

    UNION ALL

    SELECT
        (announcement_end_time AT TIME ZONE 'Europe/Helsinki')::DATE
    FROM {{ ref('roadwork_announcements') }}

    -- Roadwork Phases
    UNION ALL

    SELECT
        (start_time AT TIME ZONE 'Europe/Helsinki')::DATE
    FROM {{ ref('roadwork_phases') }}

    UNION ALL

    SELECT
        (end_time AT TIME ZONE 'Europe/Helsinki')::DATE
    FROM {{ ref('roadwork_phases') }}

),

date_bounds AS (

    SELECT
        MIN(date_value) AS min_date,
        MAX(date_value) AS max_date
    FROM all_dates
    WHERE date_value IS NOT NULL

),

calendar AS (

    SELECT
        generated_date::DATE AS full_date

    FROM date_bounds,

    LATERAL generate_series(
        min_date::TIMESTAMP,
        max_date::TIMESTAMP,
        INTERVAL '1 day'
    ) AS generated_date

)

SELECT
    TO_CHAR(full_date, 'YYYYMMDD')::INTEGER AS date_key,

    full_date,

    EXTRACT(YEAR FROM full_date)::INTEGER AS year,

    EXTRACT(QUARTER FROM full_date)::INTEGER AS quarter,

    EXTRACT(MONTH FROM full_date)::INTEGER AS month,

    CASE EXTRACT(MONTH FROM full_date)::INTEGER
        WHEN 1 THEN 'January'
        WHEN 2 THEN 'February'
        WHEN 3 THEN 'March'
        WHEN 4 THEN 'April'
        WHEN 5 THEN 'May'
        WHEN 6 THEN 'June'
        WHEN 7 THEN 'July'
        WHEN 8 THEN 'August'
        WHEN 9 THEN 'September'
        WHEN 10 THEN 'October'
        WHEN 11 THEN 'November'
        WHEN 12 THEN 'December'
    END AS month_name,

    EXTRACT(DAY FROM full_date)::INTEGER AS day,

    EXTRACT(ISODOW FROM full_date)::INTEGER AS day_of_week,

    CASE EXTRACT(ISODOW FROM full_date)::INTEGER
        WHEN 1 THEN 'Monday'
        WHEN 2 THEN 'Tuesday'
        WHEN 3 THEN 'Wednesday'
        WHEN 4 THEN 'Thursday'
        WHEN 5 THEN 'Friday'
        WHEN 6 THEN 'Saturday'
        WHEN 7 THEN 'Sunday'
    END AS day_name,

    EXTRACT(ISODOW FROM full_date)::INTEGER IN (6, 7)
        AS is_weekend

FROM calendar