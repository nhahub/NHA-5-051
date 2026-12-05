{% test unique_fact_weather_measurements_grain(model) %}

SELECT
    weather_station_key,
    sensor_key,
    COUNT(*) AS row_count

FROM {{ model }}

GROUP BY
    weather_station_key,
    sensor_key

HAVING COUNT(*) > 1

{% endtest %}