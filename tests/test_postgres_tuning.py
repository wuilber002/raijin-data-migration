import json
from types import SimpleNamespace

import pytest
from app import postgres_profile as profile

from app import diagnostic_host as host


def evidence(n):
    stat = dict.fromkeys(('usage_usec', 'nr_periods', 'nr_throttled', 'throttled_usec'), n)
    row = dict(dict.fromkeys(host.COUNTERS, n), started=1, observed=n, reset=None, io_reset=2)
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
        assert 'pg_stat_io' in args[-1] and 'objects' not in args[-1]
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
