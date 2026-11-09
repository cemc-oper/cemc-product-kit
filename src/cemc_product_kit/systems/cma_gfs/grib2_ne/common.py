from cemc_product_kit.grib import owned_message
from cemc_product_kit.operator import extract_region
import eccodes


def get_message_bytes(file_path, start_longitude, end_longitude, longitude_step,
                      start_latitude, end_latitude, latitude_step, count):
    """Transform one physical message; return bytes and release the owned handle."""
    with owned_message(file_path, count=count) as message:
        extract_region(message, start_longitude, end_longitude, start_latitude, end_latitude,
                       longitude_step=longitude_step, latitude_step=latitude_step)
        return eccodes.codes_get_message(message)
