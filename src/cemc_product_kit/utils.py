from typing import Union, Tuple, Dict, List, Callable
import os
from contextlib import contextmanager, ExitStack
from pathlib import Path
from tempfile import NamedTemporaryFile
from functools import wraps

from cemc_product_kit.errors import ProductQueryError as QueryError, ProductSourceError as SourceError

import eccodes
import xarray as xr
import pandas as pd
from dask.distributed import Client

from cemc_product_kit.logging import get_logger


logger = get_logger()


def extract_level(
        field: xr.DataArray,
        levels: List
) -> xr.DataArray:
    """
    抽取层次
    """
    return field.sel(
        pl=levels
    )


def extract_domain(
        field: xr.DataArray,
        lat_index: Union[int, Tuple[int, int]],
        lon_index: Union[int, Tuple[int, int]],
) -> xr.DataArray:
    """
    截取范围

    Parameters
    ----------
    field
    lat_index
    lon_index

    Returns
    -------

    """
    latitude = lat_index
    if isinstance(lat_index, Tuple):
        latitude = slice(*lat_index)
    longitude = lon_index
    if isinstance(lon_index, Tuple):
        longitude = slice(*lon_index)

    domain_field = field.isel(
        latitude=latitude,
        longitude=longitude,
    )

    return domain_field


def combine_fields(
        fields: List[xr.DataArray],
        field_record: Dict,
        dim: str="valid_time",
) -> xr.DataArray:
    """
    按维度 step 合并
    """
    field = xr.concat(fields, dim=dim)
    return field


def compute_field(
        op: Callable,
        *args,
) -> xr.DataArray:
    """
    计算要素场
    """
    return op(*args)


def cal_run_time(func) -> Callable:
    """
    A function wrapper to print function's run time.

    Parameters
    ----------
    func

    Returns
    -------
    Callable
    """
    @wraps(func)
    def wrapper(*args, **kwargs):
        start_time = pd.Timestamp.now()
        result = func(*args, **kwargs)
        end_time = pd.Timestamp.now()
        print("[cal_run_time] function run time:", end_time - start_time)
        return result
    return wrapper


def create_dask_client(
        engine: str = "local",
        client_kwargs: Dict = None
) -> Client:
    """
    Create dask client with scheduler and workers.

    Parameters
    ----------
    engine
        how to create dask workers:

        * local
        * mpi (require dask_mpi)
    client_kwargs
        used as args when create ``dask.distributed``
    Returns
    -------
    Client
    """
    # close Heartbeat check, see the following page:
    #
    #   https://dask.discourse.group/t/dask-workers-killed-because-of-heartbeat-fail/856/3
    from dask import config as cfg
    cfg.set({'distributed.scheduler.worker-ttl': None})

    if client_kwargs is None:
        client_kwargs = dict()

    if engine == "local":
        client = Client(**client_kwargs)
    elif engine == "mpi":
        from dask_mpi import initialize
        initialize(
            # nanny=False,
            # protocol='tcp',
            interface="ib0",
            dashboard=False,
            nthreads=1,
            # local_directory=os.getcwd()
            local_directory=os.getenv('TMPDIR'),  # use ${TMPDIR} in HPC2023
            # exit=False,
        )
        client = Client(**client_kwargs)

        # use in SLURM.
        # We expect SLURM_NTASKS workers
        N = int(os.getenv('SLURM_NTASKS')) - 2

        logger.info("wait for workers and report...")
        client.wait_for_workers(n_workers=N)
        logger.info("wait for workers and report...done")

        num_workers = len(client.scheduler_info()['workers'])
        logger.info("%d workers available and ready" % num_workers)
        # print(client.scheduler_info())

    else:
        raise ValueError(f"engine is not supported: {engine}")

    return client


def get_message_count(file_path) -> int:
    """
    Get total number of GRIB messages in one GRIB file.

    Parameters
    ----------
    file_path

    Returns
    -------
    int
    """
    try:
        with open(file_path, "rb") as f:
            total_count = eccodes.codes_count_in_file(f)
            if total_count == 0 and f.seek(0, 2):
                raise SourceError("decode_failed", "/source", "Nonempty input contains no GRIB messages", {"source": str(file_path)})
    except FileNotFoundError as exc:
        raise SourceError("resource_not_found", "/source", str(exc), {"source": str(file_path)}) from exc
    except PermissionError as exc:
        raise SourceError("permission_denied", "/source", str(exc), {"source": str(file_path)}) from exc
    except OSError as exc:
        raise SourceError("io_error", "/source", str(exc), {"source": str(file_path)}) from exc
    except eccodes.CodesInternalError as exc:
        raise SourceError("decode_failed", "/source", str(exc), {"source": str(file_path)}) from exc
    if total_count == 0:
        raise QueryError("no_match", "/source", "Input contains no GRIB messages", {"source": str(file_path)})
    return total_count


@contextmanager
def atomic_outputs(file_paths):
    """Stage every product before publication; processing failures preserve destinations.

    Each final rename is atomic. Multiple destinations are not a filesystem transaction.
    """
    paths = [Path(p) for p in file_paths]
    if not paths or len({p.resolve() for p in paths}) != len(paths):
        raise QueryError("invalid_config", "/outputs", "Output paths must be nonempty and distinct")
    staged = []
    try:
        with ExitStack() as stack:
            files = []
            for path in paths:
                path.parent.mkdir(parents=True, exist_ok=True)
                file = stack.enter_context(NamedTemporaryFile(mode="wb", prefix="." + path.name + ".", suffix=".tmp", dir=path.parent, delete=False))
                staged.append(Path(file.name))
                files.append(file)
            yield files
        for temporary, path in zip(staged, paths):
            temporary.replace(path)
    finally:
        for temporary in staged:
            temporary.unlink(missing_ok=True)
