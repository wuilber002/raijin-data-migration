import json
from types import SimpleNamespace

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
