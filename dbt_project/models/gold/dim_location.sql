
{{ config(materialized='table') }}

SELECT
    l.location_code,

    l.feature_id,

    l.road_name,
    l.first_name,
    l.second_name,
    l.geocode,

    l.subtype_code,
    st.description_en AS subtype_description_en,
    st.description_fi AS subtype_description_fi,

    l.urban,

    l.area_ref,

    l.linear_ref,
    l.neg_offset,
    l.pos_offset,


    l.order_of_point,
    l.road_junction,

    l.longitude,
    l.latitude,

    l.location_version,
    l.data_updated_time

FROM {{ ref('traffic_locations') }} l

LEFT JOIN {{ ref('traffic_location_subtypes') }} st
    ON l.subtype_code = st.subtype_code
