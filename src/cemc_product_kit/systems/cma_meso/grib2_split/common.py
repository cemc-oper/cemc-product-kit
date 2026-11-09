"""MESO originals are owned here; each area gets an independently owned clone."""
import eccodes

from cemc_product_kit.grib import owned_message
from cemc_product_kit.operator import extract_region, decode_field


def get_message_bytes_list(file_path, count, areas):
    with owned_message(file_path, count=count) as message:
        values = decode_field(message).values
        result = []
        for area in areas:
            clone = eccodes.codes_clone(message)
            result.append(get_message_bytes(
                clone, area.start_longitude, area.end_longitude, area.longitude_step,
                area.start_latitude, area.end_latitude, area.latitude_step, values=values,
            ))
        return result


def get_message_bytes(message, start_longitude, end_longitude, longitude_step,
                      start_latitude, end_latitude, latitude_step, values=None):
    """Consume the supplied handle, releasing it on both success and failure."""
    try:
        extract_region(message, start_longitude, end_longitude, start_latitude, end_latitude,
                       longitude_step=longitude_step, latitude_step=latitude_step, values=values)
        return eccodes.codes_get_message(message)
    finally:
        eccodes.codes_release(message)


def get_output_file_name(area):
    return area.filename.format(name=area.name)
