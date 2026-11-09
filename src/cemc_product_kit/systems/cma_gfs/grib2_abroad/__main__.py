from pathlib import Path
from typing import Optional

import typer
import json

from reki.data_finder import find_local_file

from cemc_product_kit.times import parse_time_options

app = typer.Typer()


data_type = "cma_gfs_gmf/grib2/orig"


@app.command()
def serial(
        start_time: Optional[str] = None,
        forecast_time: Optional[str] = None,
        input_file_path: Optional[Path] = None,
        output_file_path: Path = typer.Option(...),
        parameters_file: Optional[Path] = None,
):
    from cemc_product_kit.systems.cma_gfs.grib2_abroad.task_serial import make_grib2_abroad_by_serial

    if input_file_path is None:
        start_time, forecast_time = parse_time_options(start_time, forecast_time)
        input_file_path = find_local_file(
            data_type,
            start_time=start_time,
            forecast_time=forecast_time
        )

    if input_file_path is None:
        print("input file path is empty. Please check options.")
        raise typer.Exit(code=2)

    make_grib2_abroad_by_serial(
        input_file_path=input_file_path,
        output_file_path=output_file_path,
        parameters=json.loads(parameters_file.read_text()) if parameters_file is not None else None,
    )


@app.command()
def dask_v1(
        start_time: Optional[str] = None,
        forecast_time: Optional[str] = None,
        input_file_path: Optional[Path] = None,
        output_file_path: Path = typer.Option(...),
        parameters_file: Optional[Path] = None,
        engine: str = "local",
        n_workers: Optional[int] = None,
):
    from cemc_product_kit.systems.cma_gfs.grib2_abroad.task_dask_v1 import make_grib2_abroad_by_dask_v1

    if input_file_path is None:
        start_time, forecast_time = parse_time_options(start_time, forecast_time)
        input_file_path = find_local_file(
            data_type,
            start_time=start_time,
            forecast_time=forecast_time
        )

    if input_file_path is None:
        print("input file path is empty. Please check options.")
        raise typer.Exit(code=2)

    make_grib2_abroad_by_dask_v1(
        input_file_path=input_file_path,
        output_file_path=output_file_path,
        parameters=json.loads(parameters_file.read_text()) if parameters_file is not None else None,
        engine=engine,
        n_workers=n_workers,
    )


if __name__ == "__main__":
    app()
