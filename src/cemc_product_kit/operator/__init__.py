"""In-place grid transforms on borrowed handles; callers retain ownership."""

import eccodes
import numpy as np
import xarray as xr

from cemc_product_kit.errors import ProductQueryError as QueryError
from reki.operator.area import extract_region as extract_region_field
from reki.operator.regrid import interpolate_grid as interpolate_grid_field
from reki.readers.grib.eccodes import create_data_array_from_message
from reki.readers.grib.common import MISSING_VALUE


def decode_field(message, values=None):
    """Use public decoding and preserve ecCodes' increment-based native axes.

    Some MESO endpoints differ from first + (n - 1) * step by two microdegrees.
    Spreading that rounding error with linspace would move every interior point.
    """
    if (eccodes.codes_get(message, "gridType") != "regular_ll"
            or eccodes.codes_get(message, "jPointsAreConsecutive")
            or eccodes.codes_get(message, "alternativeRowScanning")):
        raise QueryError("unsupported", "/grid", "Products require a regular latitude/longitude grid in row scan order")
    field = create_data_array_from_message(message, fill_missing_value=np.nan, values=values)
    coordinates = {}
    for axis, size, increment, scan, positive in [
        ("latitude", "Nj", "jDirectionIncrementInDegrees", "jScansPositively", 1),
        ("longitude", "Ni", "iDirectionIncrementInDegrees", "iScansNegatively", 0),
    ]:
        count = eccodes.codes_get(message, size)
        first = eccodes.codes_get(message, axis + "OfFirstGridPointInDegrees")
        last = eccodes.codes_get(message, axis + "OfLastGridPointInDegrees")
        direction = 1 if eccodes.codes_get(message, scan) == positive else -1
        coordinates[axis] = first + np.arange(count) * direction * eccodes.codes_get(message, increment)
        coordinates[axis][-1] = last
    return field.assign_coords(coordinates)


def _encode_grid(message, field):
    """Encode values in row-major order with matching geometry and bitmap."""
    lat = field.latitude.values
    lon = field.longitude.values
    if len(lat) < 2 or len(lon) < 2:
        raise QueryError("incompatible_grid", "/grid", "Products require at least two points on each axis")
    for name, coordinates, size, increment in [
        ("longitude", lon, "Ni", "iDirectionIncrementInDegrees"),
        ("latitude", lat, "Nj", "jDirectionIncrementInDegrees"),
    ]:
        eccodes.codes_set(message, name + "OfFirstGridPointInDegrees", float(coordinates[0]))
        eccodes.codes_set(message, name + "OfLastGridPointInDegrees", float(coordinates[-1]))
        eccodes.codes_set(message, increment, float(abs(coordinates[1] - coordinates[0])))
        eccodes.codes_set(message, size, len(coordinates))
    eccodes.codes_set(message, "iScansNegatively", int(lon[1] < lon[0]))
    eccodes.codes_set(message, "jScansPositively", int(lat[1] > lat[0]))
    eccodes.codes_set(message, "jPointsAreConsecutive", 0)
    eccodes.codes_set(message, "alternativeRowScanning", 0)
    values = field.transpose("latitude", "longitude").values.ravel().copy()
    missing = np.isnan(values)
    if np.isinf(values).any():
        raise QueryError("invalid_query", "/values", "Infinite product values cannot be encoded")
    # Choose a sentinel absent from valid values; equality must not erase real data.
    sentinel = MISSING_VALUE
    while np.any(values[~missing] == sentinel):
        sentinel *= 2
    values[missing] = sentinel
    eccodes.codes_set(message, "missingValue", sentinel)
    eccodes.codes_set(message, "bitmapPresent", int(missing.any()))
    eccodes.codes_set_values(message, values)
    return message


def extract_region(message, start_longitude, end_longitude, start_latitude, end_latitude,
                   longitude_step=None, latitude_step=None, values=None):
    """Select existing grid coordinates, including paired exact subsampling steps."""
    if (longitude_step is None) != (latitude_step is None):
        raise QueryError("invalid_query", "/grid", "longitude_step and latitude_step must be set together")
    if longitude_step is not None and (longitude_step <= 0 or latitude_step <= 0):
        raise QueryError("invalid_query", "/grid", "Grid steps must be positive")
    field = decode_field(message, values=values)
    target = extract_region_field(
        field, start_longitude=start_longitude, end_longitude=end_longitude,
        start_latitude=start_latitude, end_latitude=end_latitude,
        longitude_step=longitude_step, latitude_step=latitude_step,
    )
    return _encode_grid(message, target)


def interpolate_grid(message, latitude, longitude):
    """Linear interpolation; out-of-domain points remain missing in the bitmap."""
    field = decode_field(message)
    target = xr.DataArray(np.empty((len(latitude), len(longitude))),
                          coords={"latitude": latitude, "longitude": longitude},
                          dims=["latitude", "longitude"])
    result = interpolate_grid_field(field, target, scheme="linear", engine="scipy",
                                    bounds_error=False, fill_value=np.nan)
    return _encode_grid(message, result)
