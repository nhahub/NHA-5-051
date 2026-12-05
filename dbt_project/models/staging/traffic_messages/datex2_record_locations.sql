
{{ config(
    materialized='incremental',
    incremental_strategy='append'
) }}

WITH source_records AS (

    SELECT
        id AS raw_message_id,

        data -> 'data' ->> '@id' AS record_id,

        (data -> 'data' ->> '@version')::INTEGER AS version,

        data -> 'data' -> 'sit:locationReference' AS location_reference,

        fetched_at

    FROM {{ source('raw', 'kafka_messages') }}

    WHERE topic = 'traffic.datex2.raw'

    {% if is_incremental() %}
        AND id > (
            SELECT COALESCE(MAX(raw_message_id), 0)
            FROM {{ this }}
        )
    {% endif %}

),

locations AS (

    SELECT
        raw_message_id,
        record_id,
        version,

        location_reference ->> '@xsi:type' AS location_type,

        (
            location_reference
                -> 'loc:pointByCoordinates'
                -> 'loc:pointCoordinates'
                ->> 'loc:longitude'
        )::DOUBLE PRECISION AS point_easting,

        (
            location_reference
                -> 'loc:pointByCoordinates'
                -> 'loc:pointCoordinates'
                ->> 'loc:latitude'
        )::DOUBLE PRECISION AS point_northing,

        (
            location_reference
                -> 'loc:pointByCoordinates'
                ->> 'loc:bearing'
        )::DOUBLE PRECISION AS bearing,

        location_reference
            -> 'loc:alertCLinear'
            ->> 'loc:alertCLocationCountryCode'
            AS country_code,

        location_reference
            -> 'loc:alertCLinear'
            ->> 'loc:alertCLocationTableNumber'
            AS table_number,

        location_reference
            -> 'loc:alertCLinear'
            ->> 'loc:alertCLocationTableVersion'
            AS table_version,

        location_reference
            -> 'loc:alertCLinear'
            -> 'loc:alertCDirection'
            ->> 'loc:alertCDirectionCoded'
            AS direction_coded,

        location_reference
            -> 'loc:alertCLinear'
            -> 'loc:alertCDirection'
            ->> 'loc:alertCAffectedDirection'
            AS affected_direction,

        location_reference
            -> 'loc:alertCLinear'
            -> 'loc:alertCMethod4PrimaryPointLocation'
            -> 'loc:alertCLocation'
            ->> 'loc:specificLocation'
            AS primary_specific_location,

        (
            location_reference
                -> 'loc:alertCLinear'
                -> 'loc:alertCMethod4PrimaryPointLocation'
                -> 'loc:offsetDistance'
                ->> 'loc:offsetDistance'
        )::DOUBLE PRECISION AS primary_offset_distance,

        location_reference
            -> 'loc:alertCLinear'
            -> 'loc:alertCMethod4SecondaryPointLocation'
            -> 'loc:alertCLocation'
            ->> 'loc:specificLocation'
            AS secondary_specific_location,

        (
            location_reference
                -> 'loc:alertCLinear'
                -> 'loc:alertCMethod4SecondaryPointLocation'
                -> 'loc:offsetDistance'
                ->> 'loc:offsetDistance'
        )::DOUBLE PRECISION AS secondary_offset_distance,

        COALESCE(
            location_reference
                -> 'loc:supplementaryPositionalDescription'
                -> 'loc:roadInformation'
                ->> 'loc:roadNumber',

            location_reference
                -> 'loc:secondarySupplementaryDescription'
                -> 'loc:roadInformation'
                ->> 'loc:roadNumber'
        ) AS road_number,

        COALESCE(
            location_reference
                -> 'loc:supplementaryPositionalDescription'
                -> 'loc:roadInformation'
                ->> 'loc:roadName',

            location_reference
                -> 'loc:secondarySupplementaryDescription'
                -> 'loc:roadInformation'
                ->> 'loc:roadName'
        ) AS road_name,

        location_reference AS original_location_reference,

        fetched_at

    FROM source_records

)

SELECT *
FROM locations
