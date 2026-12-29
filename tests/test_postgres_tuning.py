import json
from copy import deepcopy
from types import SimpleNamespace

import pytest
from app import postgres_profile as profile
from app import host_resources, postgres_rebalance as policy

from app import diagnostic_host as host


def evidence(n):
    stat = dict.fromkeys(('usage_usec', 'nr_periods', 'nr_throttled', 'throttled_usec'), n)
    row = dict(dict.fromkeys(host.COUNTERS, n), started=1, observed=n, reset=None, io_reset=2,
               dead_ratio=0, modified_ratio=0)
    return dict(boot_id='a', postgres=row, containers=[
        dict(name='raijin-postgres', started_at='now', cgroup={'cpu.stat': stat})])


def test_interval_rejects_reset_restart_and_gaps():
    a, b = evidence(5), evidence(65)
    d = host.postgres_interval(a, b)
    assert d['seconds'] == d['temp_bytes'] == d['cpu']['nr_periods'] == 60
    b['boot_id'] = 'other'
    assert 'cpu' not in host.postgres_interval(a, b)
    for other in (None, {}, a, evidence(200), dict(postgres=None)):
        assert host.postgres_interval(a, other) is None
    for key in ('started', 'reset', 'io_reset', 'temp_bytes'):
        assert host.postgres_interval(a, dict(postgres=dict(b['postgres'], **{key: 0}))) is None


def test_probe_is_read_only_and_rejects_missing_evidence():
    row = evidence(100)['postgres']
    def run(args, **options):
        assert options['timeout'] == 3 and 'default_transaction_read_only=on' in args[3]
        assert 'pg_stat_io' in args[-1] and 'pg_stat_user_tables' in args[-1]
        assert 'FROM objects' not in args[-1] and 'JOIN objects' not in args[-1]
        return SimpleNamespace(stdout=json.dumps(dict(row, private='SECRET')).encode())
    assert host.postgres_sample(run) == row
    row.pop('blks_hit')
    assert host.postgres_sample(run) is None


@pytest.mark.parametrize('limit,expected', [(2048, 512), (8857, 2048), (12288, 3072), (65536, 3072)])
def test_memory_profile_is_capped(limit, expected):
    config = profile.settings(limit * profile.MIB)
    assert config['shared_buffers'] == '%dMB' % expected
    assert config['effective_cache_size'] == '%dMB' % (3 * expected)
    assert 'work_mem' not in config and 'max_connections' not in config
    assert config['autovacuum_work_mem'] == '64MB'
    with pytest.raises(ValueError):
        profile.settings(1000)


def test_profile_respects_dba_and_rollback(tmp_path):
    marker = tmp_path / 'disabled'
    def read():
        return profile.managed_settings(9287237632, tmp_path, marker)
    assert read()['shared_preload_libraries'] == 'pg_stat_statements'
    (tmp_path / 'postgresql.conf').write_text('shared_buffers = 128MB # default\n')
    assert read()['shared_buffers'] == '2048MB'
    overrides = tmp_path / 'postgresql.auto.conf'
    overrides.write_text("shared_preload_libraries = 'custom'\n")
    assert 'shared_preload_libraries' not in read()
    for line in ("include 'local.conf'", "shared_buffers = '512MB'", 'maintenance_work_mem=256MB'):
        overrides.write_text(line)
        assert not read()
    overrides.write_text('')
    marker.touch()
    assert not read()


def window():
    samples = []
    for i in range(11):
        row = evidence(60 * i)
        group = row['containers'][0]['cgroup']
        group['cpu.stat'].update(nr_periods=600*i, nr_throttled=80*i)
        group['memory.events'] = dict(oom=0, oom_kill=0, max=i)
        group['memory.stat'] = dict(workingset_refault_file=i*100)
        samples.append(dict(available=True, container_evidence=row,
                            resources=dict(cpu_percent=20, memory_percent=30)))
    return samples


def test_only_sustained_pressure_with_recent_headroom_changes_budgets(tmp_path):
    history = window()
    assert policy.choose(history + [{}], 620, 'a') == dict(policy.BASE, cpu=True, memory=True)
    assert policy.choose(history, 900, 'a') == policy.BASE
    assert policy.choose(history, 620, 'b') == policy.BASE
    assert policy.choose(history[1:], 620, 'a') == policy.BASE
    for i in range(7):
        history[i]['container_evidence']['containers'][0]['cgroup']['cpu.stat']['nr_throttled'] = 0
    assert policy.choose(history, 620, 'a') == dict(policy.BASE, memory=True)
    history[2]['resources']['memory_percent'] = 95
    assert policy.choose(history, 620, 'a') == policy.BASE
    path = tmp_path / 'bad.json'
    path.write_text('[null]')
    assert policy.select(path) == policy.BASE
    with pytest.raises(ValueError):
        policy.current(path)


@pytest.mark.parametrize('ram,cores', [(8, 2), (30, 16), (128, 64)])
def test_rebalance_preserves_workers_and_host_reserve(ram, cores):
    total = ram * host_resources.GIB
    base = host_resources.service_budgets(total, cores)
    plan = host_resources.service_budgets(total, cores, dict(cpu=True, memory=True))
    assert sum(row['cpus'] for row in plan.values()) <= cores * .90 + .001
    assert sum(row['memory_bytes'] for row in plan.values()) <= total * .90
    for role in ('web', 'transfer', 'statistics', 'controller', 'restore', 'audit', 'discovery'):
        assert base[role] == plan[role]
    if cores == 16:
        assert plan['postgres'] == dict(cpus=4, memory_bytes=9 * host_resources.GIB)
    if cores < 16:
        assert base == plan


@pytest.mark.parametrize('hot,load,delay,usage,expected', [
    ((3, 4), 20, 5500000, 141000000, True),
    ((3, 5), 20, 5500000, 141000000, False),
    ((3, 4), 45, 5500000, 141000000, False),
    ((3, 4), 20, 1000, 141000000, False),
    ((3, 4), 20, 5500000, 30000000, False),
])
def test_cpu_burst_requires_consecutive_real_pressure_and_headroom(hot, load, delay, usage, expected):
    history = window()
    for i, sample in enumerate(history):
        sample['resources'].update(cpu_count=16, cpu_percent=load)
        group = sample['container_evidence']['containers'][0]['cgroup']
        group['cpu.max'] = 3.2
        intervals = sum(1 for n in hot if n <= i)
        group['cpu.stat'].update(nr_throttled=264*intervals, throttled_usec=delay*intervals,
                                 usage_usec=usage*i)
    result = policy.choose(history, 620, 'a')
    assert result['cpu'] is expected
    assert host_resources.service_budgets(32*host_resources.GIB, 16, result)['postgres']['cpus'] == (
        4 if expected else 3.2)


def test_autovacuum_requires_sustained_churn_and_preserves_local_settings(tmp_path):
    history = window()
    for row in history[-7:]:
        row['container_evidence']['postgres'].update(dead_ratio=.18, modified_ratio=.08)
    assert not policy.choose(history, 620, 'a')['vacuum']
    history[-8]['container_evidence']['postgres'].update(dead_ratio=.1, modified_ratio=.05)
    plan = policy.choose(history, 620, 'a')
    assert plan['vacuum'] and plan['analyze']
    def settings(size):
        return profile.managed_settings(size * host_resources.GIB, tmp_path, tmp_path/'off', plan)
    assert 'autovacuum_vacuum_scale_factor' not in settings(4)
    assert settings(8)['autovacuum_vacuum_scale_factor'] == '0.10'
    assert settings(8)['autovacuum_analyze_scale_factor'] == '0.05'
    (tmp_path/'postgresql.conf').write_text('autovacuum_vacuum_scale_factor = 0.08')
    assert 'autovacuum_vacuum_scale_factor' not in settings(8)
def recent_workload(quiet=15):
    rows = window()
    last = rows[-1]
    for i in range(quiet):
        value = deepcopy(last)
        value['container_evidence']['postgres']['observed'] += (i+1)*60
        value['container_evidence']['postgres']['blks_read'] += i+1
        value['container_evidence']['containers'][0]['cgroup']['cpu.stat']['nr_periods'] += (i+1)*600
        rows.append(value)
    return rows


def test_recent_pressure_survives_idle_drain_but_requires_fresh_headroom():
    rows = recent_workload()
    now = rows[-1]['container_evidence']['postgres']['observed']+20
    assert policy._choose_window(rows[-11:], now, 'a') == policy.BASE
    details = {}
    assert policy.choose(rows, now, 'a', details) == dict(policy.BASE, cpu=True, memory=True)
    assert details['selected_windows']['memory'] == 840
    assert details['windows_evaluated'] <= 120
    assert policy.choose(rows, now+181, 'a') == policy.BASE
    rows[-1]['resources']['memory_percent'] = 80
    assert policy.choose(rows, now, 'a') == policy.BASE


def test_pressure_is_not_reused_after_database_restart_or_lookback():
    rows = recent_workload(quiet=71)
    now = rows[-1]['container_evidence']['postgres']['observed']+20
    assert policy.choose(rows, now, 'a') == policy.BASE
    rows = recent_workload()
    for value in rows[-11:]:
        value['container_evidence']['postgres']['started'] = 42
    now = rows[-1]['container_evidence']['postgres']['observed']+20
    assert policy.choose(rows, now, 'a') == policy.BASE


def test_tuning_receipt_rejects_unknown_or_unbounded_content(tmp_path):
    path = tmp_path/'receipt.json'
    value = dict(protocol=1, policy=policy.BASE, evaluated_at=1000, lookback_seconds=3600,
                 latest_sample_at=990, windows_evaluated=1, selected_windows={})
    path.write_text(json.dumps(value))
    assert host.postgres_tuning_evidence(path) == dict(available=True, **value)
    for bad in [dict(value, password='never expose'), dict(value, selected_windows={'cpu':'private'}),
                dict(value, windows_evaluated=99999), dict(value, evaluated_at=float('nan')),
                dict(value, evaluated_at=10**500)]:
        path.write_text(json.dumps(bad))
        assert not host.postgres_tuning_evidence(path)['available']
