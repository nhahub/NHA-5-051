{{ config(materialized='table') }}

WITH source_records AS (

    SELECT
        id AS raw_message_id,

        data -> 'data' ->> '@id' AS record_id,

        (data -> 'data' ->> '@version')::INTEGER AS version,

        data -> 'data' -> 'sit:locationReference' AS location_reference,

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

),

locations AS (

    SELECT
        raw_message_id,
        record_id,
        version,

        location_reference ->> '@xsi:type' AS location_type,

        -- PointLocation: Original EPSG:3067 coordinates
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

        -- Alert-C reference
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

        -- Primary point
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

        -- Secondary point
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

        -- Road information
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

        -- Preserve original source JSON
        location_reference AS original_location_reference

    FROM deduplicated

    WHERE row_number = 1

)

SELECT *
FROM locations