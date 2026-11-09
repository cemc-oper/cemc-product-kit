"""Ownership boundary for raw GRIB products; selectors use public ecCodes keys."""

from contextlib import contextmanager

import eccodes
from cemc_product_kit.errors import ProductQueryError as QueryError, ProductSourceError as SourceError
from reki.readers.grib.eccodes import load_message_from_file


@contextmanager
def owned_message(file_path, **selector):
    """Load the first match (or one-based physical count) and always release it."""
    count = selector.get("count")
    if count is not None and (isinstance(count, bool) or not isinstance(count, int) or count < 1):
        raise QueryError("invalid_query", "/count", "count must be a positive integer")
    context = {"source": str(file_path), "selector": selector}
    try:
        message = load_message_from_file(file_path, **selector)
    except FileNotFoundError as exc:
        raise SourceError("resource_not_found", "/source", str(exc), context) from exc
    except PermissionError as exc:
        raise SourceError("permission_denied", "/source", str(exc), context) from exc
    except OSError as exc:
        raise SourceError("io_error", "/source", str(exc), context) from exc
    except eccodes.CodesInternalError as exc:
        raise SourceError("decode_failed", "/source", str(exc), context) from exc
    if message is None:
        # Legacy raw selection returns None for both a missing record and a file
        # with no readable GRIB messages. Preserve the source-failure distinction.
        from cemc_product_kit.utils import get_message_count
        get_message_count(file_path)
        raise QueryError("no_match", "/input", "No GRIB message matched the product record", context)
    try:
        yield message
    except eccodes.CodesInternalError as exc:
        raise SourceError("decode_failed", "/source", str(exc), context) from exc
    finally:
        eccodes.codes_release(message)


def profile_message_bytes(file_path, record, latitude, longitude):
    """Return independent bytes; never transfer a live handle to a worker result."""
    from cemc_product_kit.operator import interpolate_grid

    processes = record.get("process", [])
    for process in processes:
        if process.get("type") != "set":
            raise QueryError("unsupported", "/process", "Only explicit set operations are supported")
    with owned_message(file_path, **record["input"]) as message:
        interpolate_grid(message, latitude=latitude, longitude=longitude)
        for process in processes:
            for key, value in process["keys"].items():
                eccodes.codes_set(message, key, value)
        return eccodes.codes_get_message(message)
