{% test unique_bridge_traffic_announcement_features_grain(model) %}

SELECT
    situation_id,
    version,
    announcement_index,
    feature_index
FROM {{ model }}
GROUP BY
    situation_id,
    version,
    announcement_index,
    feature_index
HAVING COUNT(*) > 1

{% endtest %}