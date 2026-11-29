{{ config(materialized='table') }}

WITH source_records AS (

    SELECT
        id AS raw_message_id,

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

),

deduplicated AS (

    SELECT
        *,

        ROW_NUMBER() OVER (
            PARTITION BY record_id, version
            ORDER BY fetched_at DESC, raw_message_id DESC
        ) AS row_number

    FROM source_records

)

SELECT
    raw_message_id,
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
    weather_related_road_condition_type

FROM deduplicated

WHERE row_number = 1