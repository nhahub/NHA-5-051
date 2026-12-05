
{{ config(
    materialized='incremental',
    incremental_strategy='append'
) }}

WITH source_records AS (

    SELECT
        id AS raw_message_id,
        record_index,

        data -> 'data' ->> '@id' AS record_id,

        (data -> 'data' ->> '@version')::INTEGER AS version,

        data -> 'data' ->> '@xsi:type' AS record_type,

        data -> 'data' ->> 'sit:abnormalTrafficType'
            AS abnormal_traffic_type,

        data -> 'data' ->> 'sit:accidentType'
            AS accident_type,

        data -> 'data' ->> 'sit:obstructionType'
            AS obstruction_type,

        data -> 'data' ->> 'sit:roadMaintenanceType'
            AS road_maintenance_type,

        data -> 'data' ->> 'sit:poorEnvironmentType'
            AS poor_environment_type,

        data -> 'data' ->> 'sit:roadOrCarriagewayOrLaneManagementType'
            AS road_or_carriageway_or_lane_management_type,

        data -> 'data' ->> 'sit:complianceOption'
            AS compliance_option,

        data -> 'data' ->> 'sit:vehicleObstructionType'
            AS vehicle_obstruction_type,

        data -> 'data' ->> 'sit:weatherRelatedRoadConditionType'
            AS weather_related_road_condition_type,

        fetched_at

    FROM {{ source('raw', 'kafka_messages') }}

    WHERE topic = 'traffic.datex2.raw'

    {% if is_incremental() %}
        AND id > (
            SELECT COALESCE(MAX(raw_message_id), 0)
            FROM {{ this }}
        )
    {% endif %}

)

SELECT
    raw_message_id,
    record_index,
    record_id,
    version,
    record_type,

    abnormal_traffic_type,
    accident_type,
    obstruction_type,
    road_maintenance_type,
    poor_environment_type,
    road_or_carriageway_or_lane_management_type,
    compliance_option,
    vehicle_obstruction_type,
    weather_related_road_condition_type,

    fetched_at

FROM source_records
