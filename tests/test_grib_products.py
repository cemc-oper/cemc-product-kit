import importlib
import pickle
from contextlib import contextmanager

import eccodes as ec
import numpy as np
import pytest

from reki import QueryError, SourceError
from cemc_product_kit import grib, operator
from cemc_product_kit.errors import ProductQueryError, ProductSourceError
from cemc_product_kit.systems.cma_gfs.grib2_ne.common import get_message_bytes
from cemc_product_kit.systems.cma_meso.grib2_split.common import get_message_bytes_list
from cemc_product_kit.systems.cma_meso.grib2_split.config import Area
from cemc_product_kit.utils import atomic_outputs


def decode(raw):
    m = ec.codes_new_from_message(raw)
    try:
        ni, nj = ec.codes_get(m, 'Ni'), ec.codes_get(m, 'Nj')
        values = ec.codes_get_array(m, 'values').reshape(nj, ni)
        bitmap = ec.codes_get_array(m, 'bitmap').reshape(nj, ni) if ec.codes_get(m, 'bitmapPresent') else np.ones((nj, ni))
        return values, bitmap, {k: ec.codes_get(m, k) for k in ['parameterCategory', 'parameterNumber', 'jScansPositively']}
    finally:
        ec.codes_release(m)


@pytest.mark.parametrize('count,number', [(1, 0), (2, 2)])
def test_physical_order_and_bitmap(grib_file, count, number):
    raw = get_message_bytes(grib_file, 1, 3, None, 1, 3, None, count)
    values, bitmap, metadata = decode(raw)
    expected = (np.arange(25).reshape(5, 5) + number * 100)[1:4, 1:4]
    np.testing.assert_equal(values[bitmap.astype(bool)], expected[bitmap.astype(bool)])
    assert bitmap[1, 1] == 0 and bitmap.sum() == 8
    assert metadata['parameterNumber'] == number and metadata['jScansPositively'] == 0


def test_exact_subsampling_sets_scan_direction(grib_file):
    values, bitmap, metadata = decode(get_message_bytes(grib_file, 0, 4, 2, 0, 4, 2, 1))
    expected = np.arange(25).reshape(5, 5)[::-2, ::2]
    np.testing.assert_equal(values[bitmap.astype(bool)], expected[bitmap.astype(bool)])
    assert metadata['jScansPositively'] == 1


@pytest.mark.parametrize('count,code', [(0, 'invalid_query'), (-1, 'invalid_query'), (True, 'invalid_query'), (1.5, 'invalid_query'), (3, 'no_match')])
def test_invalid_or_missing_count(grib_file, count, code):
    with pytest.raises(QueryError) as error:
        with grib.owned_message(grib_file, count=count):
            pass
    assert error.value.code == code


def test_count_takes_precedence_and_bytes_outlive_handle(grib_file):
    with grib.owned_message(grib_file, count=2, parameter={'parameterNumber': 222}) as m:
        raw = ec.codes_get_message(m)
    assert decode(raw)[2]['parameterNumber'] == 2


def test_owned_message_preserves_exact_bytes_in_physical_order(grib_file):
    records = []
    for count in (1, 2):
        with grib.owned_message(grib_file, count=count) as message:
            records.append(ec.codes_get_message(message))
    assert b''.join(records) == grib_file.read_bytes()
    assert [decode(raw)[2]['parameterNumber'] for raw in records] == [0, 2]


@pytest.mark.parametrize('bounds', [(100, 110, None, 0, 4, None), (0, 4, None, 0, 0, None), (0, 4, 1, 0, 4, None), (0, 4, -1, 0, 4, 1)])
def test_transform_failure_releases_owned_handle(grib_file, monkeypatch, bounds):
    release = ec.codes_release
    released = []
    def track(m):
        released.append(m)
        release(m)
    monkeypatch.setattr(ec, 'codes_release', track)
    with pytest.raises((QueryError, KeyError)):
        get_message_bytes(grib_file, *bounds, 1)
    assert released and len(released) == len(set(released))


def test_missing_file_is_source_failure(tmp_path):
    with pytest.raises(SourceError) as error:
        with grib.owned_message(tmp_path / 'missing', count=1):
            pass
    assert error.value.code == 'resource_not_found'


@pytest.mark.parametrize('error', [ProductQueryError('no_match', '/input', 'Missing', {'a': 1}), ProductSourceError('decode_failed', '/source', 'Broken', {'a': 2})])
def test_worker_error_payload_survives_pickle(error):
    assert pickle.loads(pickle.dumps(error)).to_dict() == error.to_dict()


def test_meso_clones_preserve_reused_values_and_bitmap(grib_file, monkeypatch):
    areas = [Area('a', '{name}.grib2', 1, 3, 1, 3), Area('b', '{name}.grib2', 0, 4, 0, 4, 2, 2)]
    result = get_message_bytes_list(grib_file, 1, areas)
    assert decode(result[0])[1].sum() == 8
    assert decode(result[1])[1].sum() == 8
    assert decode(result[1])[2]['jScansPositively'] == 1


def test_meso_clones_and_original_released_after_failure(grib_file, monkeypatch):
    from cemc_product_kit.systems.cma_meso.grib2_split import common
    released = []; release = ec.codes_release
    def track(m):
        released.append(m); release(m)
    monkeypatch.setattr(ec, 'codes_release', track)
    monkeypatch.setattr(common, 'extract_region', lambda *a, **k: (_ for _ in ()).throw(RuntimeError('transform failed')))
    with pytest.raises(RuntimeError, match='transform failed'):
        get_message_bytes_list(grib_file, 1, [Area('a', 'a.grib2', 1, 3, 1, 3)])
    assert len(released) == 2 and len(set(released)) == 2


def test_atomic_outputs_preserve_all_destinations_on_processing_failure(tmp_path):
    paths = [tmp_path/'a', tmp_path/'b']
    for path in paths: path.write_bytes(b'previous')
    with pytest.raises(RuntimeError):
        with atomic_outputs(paths) as files:
            files[0].write(b'partial'); raise RuntimeError('failure')
    assert all(p.read_bytes() == b'previous' for p in paths)
    assert sorted(p.name for p in tmp_path.iterdir()) == ['a', 'b']
    with atomic_outputs(paths) as files:
        for file in files: file.write(b'complete')
    assert all(p.read_bytes() == b'complete' for p in paths)


@pytest.mark.parametrize('paths', [[], ['a', 'a']])
def test_duplicate_or_empty_outputs_rejected(paths):
    with pytest.raises(QueryError):
        with atomic_outputs(paths): pass


@pytest.mark.parametrize('profile,expected', [('nsmc', 435), ('abroad', 97)])
def test_profiles_are_native_ordered_and_not_deduplicated(profile, expected):
    records = importlib.import_module(f'cemc_product_kit.systems.cma_gfs.grib2_{profile}.common').get_parameters()
    assert len(records) == expected
    for record in records:
        assert isinstance(record['input']['parameter'], dict)
        assert {'discipline', 'parameterCategory', 'parameterNumber'} <= record['input']['parameter'].keys()
        assert record['input'].get('level_type') != 'pl'
    assert len({str(record) for record in records}) < expected if profile == 'nsmc' else True


@pytest.mark.parametrize('profile', ['nsmc', 'abroad'])
def test_profile_missing_and_unsupported_process_raise(grib_file, profile):
    module = importlib.import_module(f'cemc_product_kit.systems.cma_gfs.grib2_{profile}.common')
    with pytest.raises(QueryError) as error:
        module.get_message_bytes(grib_file, {'input': {'parameter': {'parameterNumber': 250}}})
    assert error.value.code == 'no_match'
    with pytest.raises(QueryError) as error:
        module.get_message_bytes(grib_file, {'input': {}, 'process': [{'type': 'unknown'}]})
    assert error.value.code == 'unsupported'


@pytest.mark.parametrize('profile', ['nsmc', 'abroad'])
def test_serial_profile_missing_record_does_not_publish(grib_file, tmp_path, profile):
    module = importlib.import_module(f'cemc_product_kit.systems.cma_gfs.grib2_{profile}.task_serial')
    output = tmp_path/'output'; output.write_bytes(b'previous')
    with pytest.raises(QueryError):
        getattr(module, f'make_grib2_{profile}_by_serial')(grib_file, output, parameters=[{'input': {'parameter': {'parameterNumber': 250}}}])
    assert output.read_bytes() == b'previous' and not list(tmp_path.glob('.*.tmp'))


def test_operator_borrows_handle_on_failure(grib_file):
    with grib.owned_message(grib_file, count=1) as message:
        with pytest.raises(QueryError):
            operator.extract_region(message, 100, 110, 0, 4)
        assert ec.codes_get(message, 'Ni') == 5


def test_valid_missing_sentinel_is_not_masked(grib_file):
    import xarray as xr
    from reki.readers.grib.common import MISSING_VALUE
    with grib.owned_message(grib_file, count=1) as message:
        data = xr.DataArray(np.full((2, 2), MISSING_VALUE), coords={'latitude': [1., 0.], 'longitude': [0., 1.]}, dims=['latitude', 'longitude'])
        operator._encode_grid(message, data)
        assert ec.codes_get(message, 'bitmapPresent') == 0
        assert np.isfinite(ec.codes_get_array(message, 'values')).all()


def test_interpolation_encodes_missing_and_preserves_borrowed_handle(grib_file):
    with grib.owned_message(grib_file, count=1) as message:
        operator.interpolate_grid(message, latitude=np.array([5., 3.5, .5, -1.]), longitude=np.array([.5, 3.5]))
        raw = ec.codes_get_message(message)
        assert ec.codes_get(message, 'jScansPositively') == 0
    values, bitmap, _ = decode(raw)
    np.testing.assert_equal(bitmap, [[0, 0], [1, 1], [1, 1], [0, 0]])
    np.testing.assert_allclose(values[1:3], [[3., 6.], [18., 21.]])


@pytest.mark.parametrize('payload,code', [(b'', 'no_match'), (b'not GRIB', 'decode_failed')])
def test_empty_vs_corrupt_input(tmp_path, payload, code):
    from cemc_product_kit.utils import get_message_count
    path = tmp_path/'input'; path.write_bytes(payload)
    with pytest.raises((QueryError, SourceError)) as error:
        get_message_count(path)
    assert error.value.code == code


@pytest.mark.parametrize('system,task,function', [
    ('cma_gfs.grib2_ne', 'task_dask_v1', 'make_grib2_ne_by_dask_v1'),
    ('cma_gfs.grib2_ne', 'task_dask_v2', 'make_grib2_ne_by_dask_v2'),
    ('cma_gfs.grib2_nsmc', 'task_dask_v1', 'make_grib2_nsmc_by_dask_v1'),
    ('cma_gfs.grib2_abroad', 'task_dask_v1', 'make_grib2_abroad_by_dask_v1'),
    ('cma_meso.grib2_split', 'task_dask_v1', 'split_grib2_by_dask_v1'),
])
def test_dask_client_closes_on_failure(grib_file, tmp_path, monkeypatch, system, task, function):
    from cemc_product_kit.systems.cma_meso.grib2_split.config import Config
    module = importlib.import_module(f'cemc_product_kit.systems.{system}.{task}')
    class Client:
        closed = False
        def submit(self, *a, **kw): raise RuntimeError('submission failed')
        def close(self): self.closed = True
    client = Client()
    monkeypatch.setattr(module, 'create_dask_client', lambda *a, **kw: client)
    kwargs = {'input_file_path': grib_file}
    if 'grib2_split' in system:
        kwargs.update(output_path=tmp_path/'out', config=Config([Area('a', 'a', 1, 3, 1, 3)]))
    else:
        kwargs['output_file_path'] = tmp_path/'out'
    if 'grib2_ne' in system:
        kwargs.update(start_longitude=0, end_longitude=4, longitude_step=None, start_latitude=0, end_latitude=4, latitude_step=None)
    if task == 'task_dask_v2':
        def failure(*a, **kw): raise RuntimeError('submission failed')
        monkeypatch.setattr(module, 'get_message_bytes', failure)
    with pytest.raises(RuntimeError, match='submission failed'):
        getattr(module, function)(**kwargs)
    assert client.closed
    assert not list(tmp_path.glob('.*.tmp'))


def test_native_axis_does_not_spread_endpoint_rounding(grib_file):
    with grib.owned_message(grib_file, count=1) as message:
        ec.codes_set(message, 'latitudeOfFirstGridPointInDegrees', 4.000002)
        field = operator.decode_field(message)
        np.testing.assert_allclose(field.latitude.values, ec.codes_get_array(message, 'distinctLatitudes'), atol=1e-12, rtol=0)
        assert field.latitude.values[1] == pytest.approx(3.000002, abs=1e-12)


def test_meso_decodes_once_before_cloning(grib_file, monkeypatch):
    from cemc_product_kit.systems.cma_meso.grib2_split import common
    calls = []; decode_field = common.decode_field
    def track(message):
        calls.append(message); return decode_field(message)
    monkeypatch.setattr(common, 'decode_field', track)
    get_message_bytes_list(grib_file, 1, [Area('a', 'a', 1, 3, 1, 3), Area('b', 'b', 1, 3, 1, 3)])
    assert len(calls) == 1


def test_corrupt_profile_source_is_not_a_missing_record(tmp_path):
    path = tmp_path/'corrupt.grib2'; path.write_bytes(b'not GRIB')
    with pytest.raises(SourceError) as error:
        with grib.owned_message(path, parameter={'parameterNumber': 0}): pass
    assert error.value.code == 'decode_failed'
