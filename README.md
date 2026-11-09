# cemc-product-kit

NWP(Numerical weather prediction) production kit for CEMC/CMA.

Use [reki](https://github.com/cemc-oper/reki) and [dask](https://github.com/dask/dask)/[dask-mpi](https://github.com/dask/dask-mpi) to generate new data products from original GRIB2 data.

Including:

- CMA-GFS
  - grib2-ne: implemented since V4.0
  - grib2-nsmc: implemented since V4.0
  - grib2-abroad: planned in V4.0.1

## LICENSE

Copyright &copy; 2023-2024, developers at cemc-oper.

`cemc-product-kit` is licensed under [Apache License V2.0](./LICENSE) license.
## Runtime and raw-message migration

Python 3.11 or newer is required. Install the declared dependencies normally; `reki>=2026.9.1.dev101` supplies the public GRIB reader and interpolation dependencies, and `dask[distributed]` supplies the local parallel runner. MPI additionally requires the `mpi` extra and the site's MPI/SLURM configuration; local Dask validation does not establish MPI availability.

The four processors are available with `python -m cemc_product_kit.systems.cma_gfs.grib2_ne`, `cma_gfs.grib2_nsmc`, `cma_gfs.grib2_abroad`, and `cma_meso.grib2_split` under the same `cemc_product_kit.systems` prefix. Run each module with `--help` for its serial and Dask commands. GFS time-based lookup uses the `cma_gfs_gmf/grib2/orig` finder directory; an explicit `--input-file-path` bypasses lookup.

NE and MESO preserve physical message order, including repeated messages. Count starts at one. Cropping selects existing coordinates; paired positive latitude/longitude steps perform **exact coordinate subsampling**, so requested coordinates must exist in the original grid. These processors do not perform nearest-neighbor interpolation. Regular latitude/longitude grids in row scan order are supported, and output must have at least two points on each axis. Source increments determine interior coordinates, preserving the native MESO grid when rounded endpoints disagree slightly. Output scan flags follow the encoded coordinate order.

NSMC and abroad retain their ordered default tables of 435 and 97 records. Parameter selectors use native ecCodes keys and the public raw reader's **first-match** behavior. Duplicates remain duplicates. A native selector is not a canonical catalog mapping and does not imply unit conversion or availability of the complete default profile. In particular, NSMC retains its explicit legacy operation that copies selected 10 hPa fields to lower pressure labels; those copies are not independently observed upper-atmosphere fields.

For a frozen subset, serial and Dask profile commands accept `--parameters-file` containing a JSON list of native records, for example:

```json
[
  {
    "input": {
      "parameter": {"discipline": 0, "parameterCategory": 3, "parameterNumber": 5},
      "level_type": {"typeOfFirstFixedSurface:int": 100},
      "level": 500
    }
  }
]
```

```bash
python -m cemc_product_kit.systems.cma_gfs.grib2_abroad serial --input-file-path original.grib2 --parameters-file records.json --output-file-path abroad.grib2
python -m cemc_product_kit.systems.cma_gfs.grib2_abroad dask-v1 --input-file-path original.grib2 --parameters-file records.json --output-file-path abroad-parallel.grib2 --n-workers 1
python -m cemc_product_kit.systems.cma_gfs.grib2_ne dask-v2 --input-file-path original.grib2 --longitude 100:102 --latitude 30:32 --output-file-path ne.grib2 --n-workers 1 --batch-size 2
```

NSMC interpolates linearly to 0.28125 degrees and abroad to 1 degree. Points beyond the source grid, including uncovered poles, remain encoded as missing in the bitmap. Native units, physical identities and time/statistical headers remain unchanged except for explicit record processing. Repacking may round values within the output packing precision.

Grid operators borrow and mutate handles; they do not release them. File-to-bytes wrappers own and release handles on every exit. MESO decodes once and consumes a separate clone for each area. Only independent bytes cross worker boundaries. Product errors retain the public reki error payload through worker serialization: `no_match` denotes an absent record; unavailable or corrupt sources retain their source-error codes.

Missing records fail both serial and Dask runs. Products are staged until processing finishes, so processing failures preserve existing destinations and remove temporary files. Each final rename is atomic; publishing multiple area files is not a filesystem transaction if a rename itself fails. Dask clients close on success and failure.

Run local regression tests with `python -m pytest tests -q` after installing the `test` extra. Real-message evidence and the selected product scope are tracked separately in the workspace's N09E handoff; full profile availability and MPI execution require their own inputs and infrastructure.
