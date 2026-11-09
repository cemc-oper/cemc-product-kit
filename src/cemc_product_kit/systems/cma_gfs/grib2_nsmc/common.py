from typing import List, Union, Dict
from pathlib import Path

import numpy as np

from cemc_product_kit.grib import profile_message_bytes



VAR_GROUP_1_1 = [
    {"parameter": {"discipline": 0, "parameterCategory": 3, "parameterNumber": 5}},
    {"parameter": {"discipline": 0, "parameterCategory": 0, "parameterNumber": 0}},
    {"parameter": {"discipline": 0, "parameterCategory": 2, "parameterNumber": 2}},
    {"parameter": {"discipline": 0, "parameterCategory": 2, "parameterNumber": 3}},
]

LEVEL_GROUP_1_1 = [
    0.1, 0.2, 0.5, 1, 1.5, 2, 3, 4, 5, 7,
    10, 20, 30, 50, 70, 100, 150,
    200, 250, 300, 350, 400, 450, 500,
    550, 600, 650, 700, 750, 800, 850,
    900, 925, 950, 975, 1000
]

VAR_GROUP_1_2 = [
    {"parameter": {"discipline": 0, "parameterCategory": 2, "parameterNumber": 9}},
    {"parameter": {"discipline": 0, "parameterCategory": 2, "parameterNumber": 12}},
    {"parameter": {"discipline": 0, "parameterCategory": 2, "parameterNumber": 13}},
    {"parameter": {"discipline": 0, "parameterCategory": 1, "parameterNumber": 0}},
    {"parameter": {"discipline": 0, "parameterCategory": 1, "parameterNumber": 1}}
]


LEVEL_GROUP_1_2 = [
    {"input": 10, "output": 0.1},
    {"input": 10, "output": 0.2},
    {"input": 10, "output": 0.5},
    {"input": 10, "output": 1},
    {"input": 10, "output": 1.5},
    {"input": 10, "output": 2},
    {"input": 10, "output": 3},
    {"input": 10, "output": 4},
    {"input": 10, "output": 5},
    {"input": 10, "output": 7},
    10, 20, 30, 50, 70, 100, 150,
    200, 250, 300, 350, 400, 450, 500,
    550, 600, 650, 700, 750, 800, 850,
    900, 925, 950, 975, 1000
]

VAR_GROUP_2 = [
    {"input": {"parameter": {"discipline": 0, "parameterCategory": 2, "parameterNumber": 2, "typeOfLevel": "heightAboveGround", "level": 10}}},
    {"input": {"parameter": {"discipline": 0, "parameterCategory": 2, "parameterNumber": 3, "typeOfLevel": "heightAboveGround", "level": 10}}},
    {"input": {"parameter": {"discipline": 0, "parameterCategory": 0, "parameterNumber": 0, "typeOfLevel": "heightAboveGround", "level": 2}}},
    {"input": {"parameter": {"discipline": 0, "parameterCategory": 0, "parameterNumber": 0}, "level_type": "surface"}},
    {"input": {"parameter": {"discipline": 0, "parameterCategory": 3, "parameterNumber": 1}}},
    {"input": {"parameter": {"discipline": 0, "parameterCategory": 3, "parameterNumber": 0}, "level_type": "surface"}},
    {"input": {"parameter": {"discipline": 0, "parameterCategory": 1, "parameterNumber": 1, "typeOfLevel": "heightAboveGround", "level": 2}}},
    {
        "input": {
            "parameter": {"discipline": 0, "parameterCategory": 0, "parameterNumber": 0},
            "level_type": "depthBelowLandLayer",
            "level": {"first_level": 0, "second_level": 0.1}
        }
    },
    {
        "input": {
            "parameter": {"discipline": 0, "parameterCategory": 1, "parameterNumber": 0},
            "level_type": "depthBelowLandLayer",
            "level": {"first_level": 0, "second_level": 0.1}
        }
    },
    {"input": {"parameter": {"discipline": 0, "parameterCategory": 1, "parameterNumber": 10}}},
    {"input": {"parameter": {"discipline": 0, "parameterCategory": 1, "parameterNumber": 9}}},
    {"input": {"parameter": {"discipline": 0, "parameterCategory": 1, "parameterNumber": 8}}},
    {"input": {"parameter": {"discipline": 0, "parameterCategory": 0, "parameterNumber": 0, "typeOfLevel": "heightAboveGround", "level": 2}}},
    {"input": {"parameter": {"discipline": 0, "parameterCategory": 0, "parameterNumber": 0, "typeOfLevel": "heightAboveGround", "level": 2}}},
    {"input": {"parameter": {"discipline": 0, "parameterCategory": 0, "parameterNumber": 10}}},
    {"input": {"parameter": {"discipline": 0, "parameterCategory": 0, "parameterNumber": 10}}},
    {"input": {"parameter": {"discipline": 0, "parameterCategory": 4, "parameterNumber": 9}}},
    {"input": {"parameter": {"discipline": 0, "parameterCategory": 5, "parameterNumber": 5}}},
    {"input": {"parameter": {"discipline": 0, "parameterCategory": 1, "parameterNumber": 11}}},
    {"input": {"parameter": {"discipline": 0, "parameterCategory": 1, "parameterNumber": 11}}},
    {"input": {"parameter": {"discipline": 0, "parameterCategory": 19, "parameterNumber": 1}}},
    {"input": {"parameter": {"discipline": 0, "parameterCategory": 1, "parameterNumber": 11}}},
    {"input": {"parameter": {"discipline": 0, "parameterCategory": 1, "parameterNumber": 11}}},
    {"input": {"parameter": {"discipline": 0, "parameterCategory": 3, "parameterNumber": 5}, "level_type": "surface"}},
    {"input": {"parameter": {"discipline": 0, "parameterCategory": 3, "parameterNumber": 18}, "level_type": "surface"}}
]

VAR_GROUP_3 = [
    {"parameter": {"discipline": 0, "parameterCategory": 0, "parameterNumber": 6}},
    {
        "parameter": {
            "discipline": 0,
            "parameterCategory": 1,
            "parameterNumber": 225,
        }
    },
    {
        "parameter": {
            "discipline": 0,
            "parameterCategory": 1,
            "parameterNumber": 224,
        }
    },
]
LEVEL_GROUP_3 = [
    200, 250, 300, 350, 400, 450, 500,
    550, 600, 650, 700, 750, 800, 850,
    900, 925, 950, 975, 1000
]

VAR_GROUP_4 = [
    {
        "parameter": {
            "discipline": 0,
            "parameterCategory": 0,
            "parameterNumber": 224,
        }
    },
    {
        "parameter": {
            "discipline": 0,
            "parameterCategory": 2,
            "parameterNumber": 224,
        }
    },
]
LEVEL_GROUP_4 = [
    200, 500, 700, 850, 925, 1000
]
VAR_GROUP_5 = [
    {"parameter": {"discipline": 0, "parameterCategory": 0, "parameterNumber": 7}},
    {
        "parameter": {
            "discipline": 0,
            "parameterCategory": 1,
            "parameterNumber": 224,
        }
    },
    {
        "parameter": {
            "discipline": 0,
            "parameterCategory": 1,
            "parameterNumber": 225,
        }
    },
    {"parameter": {"discipline": 0, "parameterCategory": 0, "parameterNumber": 3}}
]
LEVEL_GROUP_5 = [
    500, 700, 850, 925
]
VAR_GROUP_6 = [
    {"input": {"parameter": {"discipline": 0, "parameterCategory": 0, "parameterNumber": 0, "typeOfLevel": "heightAboveGround", "level": 2}}}
]


def get_parameters() -> List:
    parameters = []
    for variable in VAR_GROUP_1_1:
        for level in LEVEL_GROUP_1_1:
            if isinstance(level, Dict):
                param = {
                    "input": {
                        **variable,
                        "level": level["input"],
                        "level_type": {"typeOfFirstFixedSurface:int": 100}
                    },
                    "process": [
                        {
                            "type": "set",
                            "keys": {
                                "scaleFactorOfFirstFixedSurface": 0,
                                "scaledValueOfFirstFixedSurface": int(level["output"] * 100)
                            }
                        }
                    ]
                }
            else:
                param = {
                    "input": {
                        **variable,
                        "level": level,
                        "level_type": {"typeOfFirstFixedSurface:int": 100}
                    }
                }
            parameters.append(param)

    for variable in VAR_GROUP_1_2:
        for level in LEVEL_GROUP_1_2:
            if isinstance(level, Dict):
                param = {
                    "input": {
                        **variable,
                        "level": level["input"],
                        "level_type": {"typeOfFirstFixedSurface:int": 100}
                    },
                    "process": [
                        {
                            "type": "set",
                            "keys": {
                                "scaleFactorOfFirstFixedSurface": 0,
                                "scaledValueOfFirstFixedSurface": int(level["output"] * 100)
                            }
                        }
                    ]
                }
            else:
                param = {
                    "input": {
                        **variable,
                        "level": level,
                        "level_type": {"typeOfFirstFixedSurface:int": 100}
                    }
                }
            parameters.append(param)

    parameters.extend(VAR_GROUP_2)

    for variable in VAR_GROUP_3:
        for level in LEVEL_GROUP_3:
            parameters.append({
                "input": {
                    **variable,
                    "level": level,
                    "level_type": {"typeOfFirstFixedSurface:int": 100}
                }
            })

    for variable in VAR_GROUP_4:
        for level in LEVEL_GROUP_4:
            parameters.append({
                "input": {
                    **variable,
                    "level": level,
                    "level_type": {"typeOfFirstFixedSurface:int": 100}
                }
            })

    for variable in VAR_GROUP_5:
        for level in LEVEL_GROUP_5:
            parameters.append({
                "input": {
                    **variable,
                    "level": level,
                    "level_type": {"typeOfFirstFixedSurface:int": 100}
                }
            })

    parameters.extend(VAR_GROUP_6)

    return parameters


def get_message_bytes(file_path: Union[Path, str], record: Dict) -> bytes:
    return profile_message_bytes(
        file_path, record,
        latitude=np.arange(90, -90 - 0.28125, -0.28125),
        longitude=np.arange(0, 360, 0.28125),
    )
