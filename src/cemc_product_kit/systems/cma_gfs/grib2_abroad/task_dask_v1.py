from pathlib import Path
from contextlib import closing
from cemc_product_kit.utils import atomic_outputs
from typing import Union

from cemc_product_kit.logging import get_logger
from cemc_product_kit.utils import cal_run_time, create_dask_client
from cemc_product_kit.systems.cma_gfs.grib2_abroad.common import get_parameters, get_message_bytes


logger = get_logger()


@cal_run_time
def make_grib2_abroad_by_dask_v1(
        input_file_path: Union[Path, str],
        output_file_path: Union[Path, str],
        engine: str = "local",
        n_workers: int | None = None,
        parameters=None,
):
    logger.info("program begin")
    parameters = get_parameters() if parameters is None else parameters
    if not parameters:
        raise ValueError("Product parameter list must be nonempty")

    if engine == "local":
        client_kwargs = dict(threads_per_worker=1)
        if n_workers is not None:
            client_kwargs["n_workers"] = n_workers
    else:
        client_kwargs = dict()
    with closing(create_dask_client(engine, client_kwargs=client_kwargs)) as client:
        print(client)

        bytes_futures = []
        for record in parameters:
            f = client.submit(get_message_bytes, input_file_path, record)
            bytes_futures.append(f)

        # def get_object(l):
        #     return l
        #
        # bytes_lists = dask.delayed(get_object)(bytes_futures)
        # f = bytes_lists.persist()
        # progress(f)
        # bytes_futures = f.compute()

        total_count = len(parameters)
        with atomic_outputs([output_file_path]) as files:
            f = files[0]
            for i, fut in enumerate(bytes_futures):
                message_bytes = client.gather(fut)
                del fut
                logger.info(f"writing message...{i + 1}/{total_count}")
                f.write(message_bytes)
                del message_bytes


        logger.info("program done")
