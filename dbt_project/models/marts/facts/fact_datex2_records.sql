
{{ config(materialized='table') }}

WITH situation_records AS (

    SELECT *
    FROM {{ ref('datex2_situation_records') }}

),

record_details AS (

    SELECT *
    FROM {{ ref('datex2_record_details') }}

),

record_locations AS (

    SELECT
        record_id,
        version,
        location_type,
        country_code,
        table_number,
        table_version,
        direction_coded,
        affected_direction,
        primary_specific_location,
        primary_offset_distance,
        secondary_specific_location,
        secondary_offset_distance,
        road_number,
        road_name
    FROM {{ ref('datex2_record_locations') }}

),

location_coordinates AS (

    SELECT
        record_id,
        version,
        longitude,
        latitude
    FROM {{ source('prepared', 'datex2_location_coordinates') }}

),

joined AS (

    SELECT
        s.record_id,
        s.version,
        s.situation_id,
        s.raw_message_id,

        s.record_type,

        d.abnormal_traffic_type,
        d.accident_type,
        d.obstruction_type,
        d.road_maintenance_type,
        d.poor_environment_type,
        d.road_or_carriageway_or_lane_management_type,
        d.compliance_option,
        d.vehicle_obstruction_type,
        d.weather_related_road_condition_type,

        s.probability_of_occurrence,
        s.safety_related_message,

        s.creation_time,
        s.version_time,
        s.first_supplier_version_time,
        s.validity_status,
        s.overall_start_time,
        s.overall_end_time,

        (s.validity_status = 'active') AS is_active,

        locations.location_type,
        locations.country_code AS alertc_country_code,
        locations.table_number AS alertc_table_number,
        locations.table_version AS alertc_table_version,
        locations.direction_coded,
        locations.affected_direction,
        locations.primary_specific_location,
        locations.primary_offset_distance,
        locations.secondary_specific_location,
        locations.secondary_offset_distance,
        locations.road_number,
        locations.road_name,

        coordinates.longitude,
        coordinates.latitude,

        s.first_seen_at,
        s.last_seen_at,
        s.fetch_count,
        s.fetched_at,
        s.kafka_timestamp,
        s.record_index,
        s.ingested_at

    FROM situation_records s

    INNER JOIN record_details d
        ON s.record_id = d.record_id
       AND s.version = d.version

    LEFT JOIN record_locations locations
        ON s.record_id = locations.record_id
       AND s.version = locations.version

    LEFT JOIN location_coordinates coordinates
        ON s.record_id = coordinates.record_id
       AND s.version = coordinates.version

),

final AS (

    SELECT
        j.*,

        TO_CHAR(
            j.creation_time AT TIME ZONE 'Europe/Helsinki',
            'YYYYMMDD'
        )::INTEGER AS creation_date_key,

        TO_CHAR(
            j.version_time AT TIME ZONE 'Europe/Helsinki',
            'YYYYMMDD'
        )::INTEGER AS version_date_key,

        TO_CHAR(
            j.overall_start_time AT TIME ZONE 'Europe/Helsinki',
            'YYYYMMDD'
        )::INTEGER AS start_date_key,

        CASE
            WHEN j.overall_end_time IS NOT NULL THEN
                TO_CHAR(
                    j.overall_end_time AT TIME ZONE 'Europe/Helsinki',
                    'YYYYMMDD'
                )::INTEGER
        END AS end_date_key

    FROM joined j

)

SELECT *
FROM final