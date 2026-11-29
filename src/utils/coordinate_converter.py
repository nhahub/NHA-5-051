from pyproj import Transformer

_transformer = Transformer.from_crs(
    "EPSG:3067",
    "EPSG:4326",
    always_xy=True
)


def convert_finland_coordinates(easting, northing):
    """
    Convert Finnish projected coordinates (EPSG:3067)
    to geographic coordinates (EPSG:4326).

    Returns:
        longitude, latitude
    """

    if easting is None or northing is None:
        return None, None

    longitude, latitude = _transformer.transform(
        easting,
        northing
    )

    return longitude, latitude