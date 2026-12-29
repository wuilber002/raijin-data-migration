"""Only local prepared clocks: no production process or provider inspection."""
import ast
from copy import deepcopy
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
import runpy
from types import SimpleNamespace

import pytest

from app import main, process_uptime as uptime

NOW = datetime(2026, 12, 29, 12, tzinfo=timezone.utc)


def unit_probe(args, **options):
    assert args[:2] == ['systemctl', 'show'] and options['timeout'] == 2
    assert args[-3:] == [name for _, name in uptime.UNITS]
    return SimpleNamespace(returncode=0, stdout=('\n\n'.join(
        'Id='+name+'\nActiveState=active\nActiveEnterTimestampMonotonic=1000000'
        for _, name in uptime.UNITS)+'\n').encode())


def point(**kwargs):
    evidence = dict(boot_id='boot-test', containers=[
        dict(name=name, state='running', started_at=(NOW-timedelta(seconds=100+i)).isoformat())
        for i, (_, name) in enumerate(uptime.CONTAINERS)])
    evidence.update(kwargs)
    return uptime.collect(evidence, run=unit_probe, now=NOW, monotonic=61)


def test_independent_process_starts_and_monotonic_unit_clocks():
    result = point(postgres={'started': (NOW-timedelta(seconds=5)).timestamp()})
    rows = {row['id']: row for row in result['items']}
    assert tuple(rows) == uptime.IDS
    assert rows['raikou_shin_worker']['seconds'] == 100
    assert rows['transfer_worker']['seconds'] == 105
    assert rows['postgres_container']['seconds'] == 5
    assert rows['postgres_container']['basis'] == 'postgres'
    assert rows['migration_systemd']['seconds'] == 60
    assert rows['migration_systemd']['basis'] == 'unit'
    assert rows['migration_systemd']['started_at'] is None


def test_missing_postmaster_evidence_cannot_revert_to_an_older_container_clock():
    row = next(row for row in point()['items'] if row['id'] == 'postgres_container')
    assert row['state'] == 'unknown' and row['seconds'] is None


def test_stopped_missing_future_and_failed_unit_probe_are_not_zero_uptime():
    def fail(*_args, **_kwargs):
        raise FileNotFoundError()
    result = uptime.collect(dict(containers=[
        dict(name='raijin-raikou-shin', state='exited'),
        dict(name='raijin-raikou-sei', state='running', started_at=(NOW+timedelta(seconds=1)).isoformat())]),
        run=fail, now=NOW)
    rows = {row['id']: row for row in result['items']}
    assert rows['raikou_shin_worker']['state'] == 'stopped'
    assert rows['raikou_sei_worker']['state'] == rows['app_container']['state'] == 'unknown'
    assert all(row['seconds'] is None for row in rows.values())


@pytest.mark.parametrize('value', ['2026-12-29T12:00:00.123456789Z',
    '2026-12-29T09:00:00.123456-03:00', '2026-12-29T12:00:00.123456+00:00'])
def test_nanosecond_and_offset_container_timestamps(value):
    assert uptime.timestamp(value) == NOW.replace(microsecond=123456)


def test_uninitialized_container_clock_is_unknown_not_two_thousand_years():
    assert uptime.timestamp('0001-01-01T00:00:00Z') is None


def test_unit_probe_is_fixed_bounded_and_rejects_oversized_output():
    def huge(*args, **kwargs):
        return SimpleNamespace(returncode=0, stdout=b'x'*8193)
    value = uptime.collect({}, run=huge, now=NOW)
    assert all(row['state'] == 'unknown' for row in value['items'])
    # Both modules run on the host, where only stdlib/Python 3.6 is assumed.
    ast.parse(Path('app/process_uptime.py').read_text(), feature_version=(3, 6))


def test_snapshot_reader_is_bounded_and_does_not_export_raw_host_fields(tmp_path):
    path = tmp_path/'runtime-diagnostics.json'
    value = point()
    value['items'][0]['private'] = 'never return'
    path.write_text(json.dumps(dict(process_uptimes=value, credentials='never return')))
    result = uptime.read_snapshot(path, now=NOW+timedelta(seconds=12))
    assert result['age_seconds'] == 12 and not result['stale']
    assert 'never return' not in json.dumps(result)
    stale = uptime.read_snapshot(path, now=NOW+timedelta(seconds=181))
    assert stale['stale'] and stale['items'][0]['seconds'] == 100
    path.write_text('x'*262145)
    assert uptime.read_snapshot(path, now=NOW) is None


@pytest.mark.parametrize('damage', ['duplicate', 'future', 'bad_count', 'missing_instance', 'unknown_number'])
def test_invalid_prepared_points_never_become_current_zeroes(tmp_path, damage):
    value = point()
    if damage == 'duplicate':
        value['items'][-1] = deepcopy(value['items'][0])
    elif damage == 'future':
        value['observed_at'] = (NOW+timedelta(hours=1)).isoformat()
    elif damage == 'bad_count':
        value['items'][0]['seconds'] = True
    elif damage == 'missing_instance':
        value['items'][0]['instance'] = None
    else:
        value['items'][0].update(state='unknown', seconds=0)
    path = tmp_path/'evidence.json'
    path.write_text(json.dumps(dict(process_uptimes=value)))
    assert uptime.read_snapshot(path, now=NOW) is None


def test_platform_feed_only_reads_already_prepared_uptimes(tmp_path, monkeypatch):
    status = tmp_path/'status.json'
    status.write_text(json.dumps(dict(available=True, generated_at=NOW.isoformat(),
        services={'app_container':'running'})))
    (tmp_path/'runtime-diagnostics.json').write_text(json.dumps(dict(process_uptimes=point())))
    monkeypatch.setattr(main, 'platform_status_file', str(status))
    monkeypatch.setattr(main, 'utcnow', lambda: NOW)
    monkeypatch.setattr(uptime, 'collect', lambda *_a, **_k: pytest.fail('No probes on HTTP'))
    result = main.platform_status()
    assert result['available']
    assert result['process_uptimes']['items'][0]['seconds'] == 100
    assert len(result['process_uptimes']['items']) == 11


def test_live_api_uptime_does_not_wait_for_host_or_migration_aggregates(tmp_path, monkeypatch):
    clock = dict(seconds=12, started_at=NOW.isoformat(), observed_at=NOW.isoformat(), cause='UNKNOWN')
    monkeypatch.setattr(main, 'platform_status_file', str(tmp_path/'missing.json'))
    monkeypatch.setattr(main.platform_uptime, 'snapshot', lambda _app: clock)
    result = main.platform_status()
    assert not result['available'] and result['raijin_uptime'] == clock


def test_standalone_host_entrypoint_persists_prepared_clocks(tmp_path, monkeypatch):
    target = tmp_path/'runtime-diagnostics.json'
    namespace = runpy.run_path('app/diagnostic_host.py', run_name='host-test')
    entry = namespace['main']
    entry.__globals__['snapshot'] = lambda: dict(containers=[], generated_at=NOW.isoformat())
    entry.__globals__['postgres_sample'] = lambda: None
    monkeypatch.setitem(__import__('sys').modules, 'process_uptime',
        SimpleNamespace(collect=lambda evidence: point()))
    monkeypatch.setattr(__import__('sys'), 'argv', ['diagnostic_host.py', str(target)])
    entry()
    result = uptime.read_snapshot(target, now=NOW)
    assert len(result['items']) == 11 and not result['stale']
