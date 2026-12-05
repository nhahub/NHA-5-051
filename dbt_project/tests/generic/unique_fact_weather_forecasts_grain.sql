{% test unique_fact_weather_forecasts_grain(model) %}

SELECT
    forecast_section_key,
    forecast_time,
    forecast_type,
    snapshot_time,
    COUNT(*) AS row_count
FROM {{ model }}
GROUP BY
    forecast_section_key,
    forecast_time,
    forecast_type,
    snapshot_time
HAVING COUNT(*) > 1

{% endtest %}