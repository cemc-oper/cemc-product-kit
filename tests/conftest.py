from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'src'))

import eccodes as ec
import numpy as np
import pytest


@pytest.fixture
def grib_file(tmp_path):
    """Two different physical messages with a real encoded missing bitmap."""
    path = tmp_path / 'fields.grib2'
    with path.open('wb') as file:
        for parameter in [0, 2]:
            message = ec.codes_grib_new_from_samples('regular_ll_sfc_grib2')
            try:
                for key, value in {
                    'Ni': 5, 'Nj': 5, 'latitudeOfFirstGridPointInDegrees': 4,
                    'latitudeOfLastGridPointInDegrees': 0, 'longitudeOfFirstGridPointInDegrees': 0,
                    'longitudeOfLastGridPointInDegrees': 4, 'iDirectionIncrementInDegrees': 1,
                    'jDirectionIncrementInDegrees': 1, 'jScansPositively': 0,
                    'parameterCategory': 0 if parameter == 0 else 2, 'parameterNumber': parameter,
                    'missingValue': 9999, 'bitmapPresent': 1,
                }.items():
                    ec.codes_set(message, key, value)
                values = np.arange(25, dtype=float) + parameter * 100
                values[12] = 9999
                ec.codes_set_values(message, values)
                file.write(ec.codes_get_message(message))
            finally:
                ec.codes_release(message)
    return path
