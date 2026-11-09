from typing import List, Union, Dict
from pathlib import Path

import numpy as np

from cemc_product_kit.grib import profile_message_bytes



VAR_GROUP_1 = [
    {"parameter": {"discipline": 0, "parameterCategory": 3, "parameterNumber": 5}},
    {"parameter": {"discipline": 0, "parameterCategory": 0, "parameterNumber": 0}},
    {"parameter": {"discipline": 0, "parameterCategory": 2, "parameterNumber": 2}},
    {"parameter": {"discipline": 0, "parameterCategory": 2, "parameterNumber": 3}},
    {"parameter": {"discipline": 0, "parameterCategory": 2, "parameterNumber": 9}},
    {"parameter": {"discipline": 0, "parameterCategory": 1, "parameterNumber": 0}},
    {"parameter": {"discipline": 0, "parameterCategory": 1, "parameterNumber": 1}},
]

LEVEL_GROUP_1 = [
    200, 300, 400, 500, 600, 700, 850, 925, 1000
]

VAR_GROUP_2 = [
    {"parameter": {"discipline": 0, "parameterCategory": 2, "parameterNumber": 12}},
    {"parameter": {"discipline": 0, "parameterCategory": 2, "parameterNumber": 13}},
]

LEVEL_GROUP_2 = [
    200, 500, 700, 850
]

VAR_GROUP_3 = [
    {"parameter": {"discipline": 0, "parameterCategory": 0, "parameterNumber": 224}},
    {"parameter": {"discipline": 0, "parameterCategory": 2, "parameterNumber": 224}},
    {"parameter": {"discipline": 0, "parameterCategory": 1, "parameterNumber": 224}},
    {"parameter": {"discipline": 0, "parameterCategory": 1, "parameterNumber": 225}},
    {"parameter": {"discipline": 0, "parameterCategory": 0, "parameterNumber": 7}},
    {"parameter": {"discipline": 0, "parameterCategory": 0, "parameterNumber": 3}},
]

LEVEL_GROUP_3 = [
    500, 700, 850
]

VAR_GROUP_4 = [
    {"input": {"parameter": {"discipline": 0, "parameterCategory": 2, "parameterNumber": 2, "typeOfLevel": "heightAboveGround", "level": 10}}},
    {"input": {"parameter": {"discipline": 0, "parameterCategory": 2, "parameterNumber": 3, "typeOfLevel": "heightAboveGround", "level": 10}}},
    {"input": {"parameter": {"discipline": 0, "parameterCategory": 0, "parameterNumber": 0, "typeOfLevel": "heightAboveGround", "level": 2}}},
    {"input": {"parameter": {"discipline": 0, "parameterCategory": 1, "parameterNumber": 1, "typeOfLevel": "heightAboveGround", "level": 2}}},
    {"input": {"parameter": {"discipline": 0, "parameterCategory": 3, "parameterNumber": 1}}},
    {"input": {"parameter": {"discipline": 0, "parameterCategory": 3, "parameterNumber": 0}, "level_type": "surface"}},
    {"input": {"parameter": {"discipline": 0, "parameterCategory": 1, "parameterNumber": 8}, "level_type": "surface"}},
    {"input": {"parameter": {"discipline": 0, "parameterCategory": 7, "parameterNumber": 2}}},
]


def get_parameters() -> List[Dict]:
    parameters = []
    for variable in VAR_GROUP_1:
        for level in LEVEL_GROUP_1:
            param = {
                "input": {
                    **variable,
                    "level": level,
                    "level_type": {"typeOfFirstFixedSurface:int": 100}
                }
            }
            parameters.append(param)

    for variable in VAR_GROUP_2:
        for level in LEVEL_GROUP_2:
            param = {
                "input": {
                    **variable,
                    "level": level,
                    "level_type": {"typeOfFirstFixedSurface:int": 100}
                }
            }
            parameters.append(param)

    for variable in VAR_GROUP_3:
        for level in LEVEL_GROUP_3:
            param = {
                "input": {
                    **variable,
                    "level": level,
                    "level_type": {"typeOfFirstFixedSurface:int": 100}
                }
            }
            parameters.append(param)

    parameters.extend(VAR_GROUP_4)

    return parameters


def get_message_bytes(file_path: Union[Path, str], record: Dict) -> bytes:
    return profile_message_bytes(
        file_path, record,
        latitude=np.arange(90, -90 - 1, -1),
        longitude=np.arange(0, 360, 1),
    )
