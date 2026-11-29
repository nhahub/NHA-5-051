SELECT
    record_id,
    version,
    longitude,
    latitude

FROM {{ ref('fact_datex2_records') }}

WHERE
    -- Coordinates must exist as a complete pair
    (longitude IS NULL) <> (latitude IS NULL)

    OR

    -- Existing coordinates must be within Finland's expected bounds
    (
        longitude IS NOT NULL
        AND (
            longitude NOT BETWEEN 19 AND 32
            OR latitude NOT BETWEEN 59 AND 70
        )
    )