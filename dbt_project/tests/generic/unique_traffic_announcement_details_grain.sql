
{% test unique_traffic_announcement_details_grain(model) %}

SELECT
    situation_id,
    version,
    announcement_index

FROM {{ model }}

GROUP BY
    situation_id,
    version,
    announcement_index

HAVING COUNT(*) > 1

{% endtest %}
