{% test unique_traffic_announcement_grain(model) %}

SELECT
    situation_id,
    version
FROM {{ model }}
GROUP BY
    situation_id,
    version
HAVING COUNT(*) > 1

{% endtest %}