{% test unique_fact_traffic_announcements_grain(model) %}

SELECT
    situation_id,
    version
FROM {{ model }}
GROUP BY
    situation_id,
    version
HAVING COUNT(*) > 1

{% endtest %}