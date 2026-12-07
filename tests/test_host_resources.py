"""Deterministic resource safety probes: no real pressure, containers or cloud."""
import json

import pytest

from app import host_resources as resources

GIB = resources.GIB


def sample(**overrides):
    return resources.Snapshot(**dict(dict(total_bytes=30 * GIB, available_bytes=12 * GIB,
        swap_total_bytes=4 * GIB, swap_free_bytes=3 * GIB), **overrides))


@pytest.mark.parametrize('ram,cpus', [(8 * GIB, 2), (16 * GIB, 4), (30 * GIB, 16), (128 * GIB, 64)])
def test_service_ceilings_leave_database_and_os_headroom(ram, cpus):
    budgets = resources.service_budgets(ram, cpus)
    assert set(budgets) == set(resources.MEMORY_PERCENT)
    assert sum(item['memory_bytes'] for item in budgets.values()) <= ram * .90
    assert sum(item['cpus'] for item in budgets.values()) <= cpus * .90 + .001
    assert budgets['postgres']['memory_bytes'] > budgets['web']['memory_bytes']
    assert budgets['web']['memory_bytes'] < ram / 10
    for item in budgets.values():
        assert item['memory_bytes'] > 0 and item['cpus'] > 0
        flags = resources.podman_arguments(item)
        assert flags[flags.index('--memory') + 1] == flags[flags.index('--memory-swap') + 1]
        assert '--cpus' in flags


@pytest.mark.parametrize('overrides,expected', [
    ({}, None),
    (dict(available_bytes=35 * 1024**2, swap_free_bytes=0), 'RESOURCE_PRESSURE_MEMORY'),
    (dict(available_bytes=6 * GIB, swap_free_bytes=0), 'RESOURCE_PRESSURE_SWAP'),
    (dict(available_bytes=12 * GIB, swap_free_bytes=0), None),
    (dict(own_limit_bytes=GIB, own_used_bytes=950 * 1024**2), 'RESOURCE_PRESSURE_CONTAINER_MEMORY'),
    (dict(load_ratio=.98), 'RESOURCE_PRESSURE_LOAD'),
    (dict(io_wait_ratio=.92), 'RESOURCE_PRESSURE_IO'),
])
def test_pause_reasons_cover_the_reported_incident_without_swap_only_false_alarm(overrides, expected):
    assert resources.pressure(sample(**overrides)) == expected


def test_resume_watermarks_are_stricter_than_initial_admission():
    middle = sample(available_bytes=4 * GIB)
    assert resources.pressure(middle) is None
    assert resources.pressure(middle, resuming=True) == 'RESOURCE_PRESSURE_MEMORY'
    assert resources.pressure(sample(), resuming=True) is None
    assert resources.pressure(sample(io_wait_ratio=.25)) is None
    assert resources.pressure(sample(io_wait_ratio=.25), resuming=True) == 'RESOURCE_PRESSURE_IO'


@pytest.mark.parametrize('overrides', [dict(total_bytes=0), dict(available_bytes=-1),
    dict(available_bytes=31 * GIB), dict(swap_free_bytes=5 * GIB), dict(own_limit_bytes=GIB),
    dict(load_ratio=float('nan')), dict(io_wait_ratio=2)])
def test_invalid_memory_evidence_cannot_admit_work(overrides):
    with pytest.raises(resources.Unavailable):
        sample(**overrides)


@pytest.mark.parametrize('v1', [False, True])
def test_probe_handles_old_kernels_without_psi_and_respects_own_container_budget(tmp_path, monkeypatch, v1):
    proc, cgroup = tmp_path / 'proc', tmp_path / 'cgroup'
    proc.mkdir(); cgroup.mkdir()
    (proc / 'meminfo').write_text('MemTotal: 31457280 kB\nMemAvailable: 12582912 kB\n'
                                  'SwapTotal: 4194304 kB\nSwapFree: 3145728 kB\n')
    (proc / 'stat').write_text('cpu  100 0 50 800 50 0 0 0 0 0\ncpu0 ignored\n')
    if v1:
        (cgroup / 'memory').mkdir()
        limit, used = cgroup / 'memory/memory.limit_in_bytes', cgroup / 'memory/memory.usage_in_bytes'
    else:
        limit, used = cgroup / 'memory.max', cgroup / 'memory.current'
    limit.write_text(str(GIB)); used.write_text(str(950 * 1024**2))
    monkeypatch.setattr(resources.os, 'getloadavg', lambda: (4.0, 3.0, 2.0))
    monkeypatch.setattr(resources.os, 'cpu_count', lambda: 16)
    probe = resources.Probe(proc=proc, cgroup=cgroup)
    first = probe.sample()
    assert first.available_bytes == 12 * GIB and first.load_ratio == .25
    assert first.io_wait_ratio is None
    assert first.memory_headroom_bytes == 74 * 1024**2
    assert resources.pressure(first) == 'RESOURCE_PRESSURE_CONTAINER_MEMORY'
    # A delta, not vmstat's first since-boot average, supplies recent I/O wait.
    (proc / 'stat').write_text('cpu  100 0 50 808 142 0 0 0 0 0\n')
    second = probe.sample()
    assert second.io_wait_ratio == .92


def test_missing_memory_probe_fails_closed_but_missing_optional_io_does_not(tmp_path, monkeypatch):
    probe = resources.Probe(proc=tmp_path, cgroup=tmp_path / 'cgroup')
    with pytest.raises(resources.Unavailable):
        probe.sample()
    (tmp_path / 'meminfo').write_text('MemTotal: 31457280 kB\nMemAvailable: 12582912 kB\n'
                                    'SwapTotal: 0 kB\nSwapFree: 0 kB\n')
    monkeypatch.setattr(resources.os, 'getloadavg', lambda: (0, 0, 0))
    assert probe.sample().io_wait_ratio is None


@pytest.mark.parametrize('v1', [False, True])
@pytest.mark.parametrize('broken', [None, 'memory', 'cpu', 'swap'])
def test_verification_reads_actual_nested_process_limits_and_fails_closed(tmp_path, monkeypatch, v1, broken):
    proc, cgroup = tmp_path / 'proc', tmp_path / 'cgroup'
    (proc / '123').mkdir(parents=True); cgroup.mkdir()
    (proc / 'meminfo').write_text('MemTotal: 31457280 kB\nMemAvailable: 12582912 kB\nSwapTotal: 0 kB\nSwapFree: 0 kB\n')
    monkeypatch.setattr(resources.os, 'cpu_count', lambda: 16)
    if v1:
        (proc / '123/cgroup').write_text('4:memory:/containers/test\n3:cpu,cpuacct:/containers/test\n')
        memory, cpu = cgroup / 'memory/containers/test', cgroup / 'cpu,cpuacct/containers/test'
        memory.mkdir(parents=True); cpu.mkdir(parents=True)
        (memory / 'memory.limit_in_bytes').write_text(str(4 * GIB if broken == 'memory' else GIB))
        (memory / 'memory.usage_in_bytes').write_text(str(100 * resources.MIB))
        (memory / 'memory.memsw.limit_in_bytes').write_text(str(2 * GIB if broken == 'swap' else GIB))
        (cpu / 'cpu.cfs_quota_us').write_text('999999' if broken == 'cpu' else '50000')
        (cpu / 'cpu.cfs_period_us').write_text('100000')
    else:
        (proc / '123/cgroup').write_text('0::/containers/test\n')
        path = cgroup / 'containers/test'; path.mkdir(parents=True)
        (path / 'memory.max').write_text('max' if broken == 'memory' else str(GIB))
        (path / 'memory.current').write_text(str(100 * resources.MIB))
        (path / 'memory.swap.max').write_text('max' if broken == 'swap' else '0')
        (path / 'cpu.max').write_text('max 100000' if broken == 'cpu' else '50000 100000')
        # An unlimited host root must not hide the process's nested quota.
        (cgroup / 'memory.max').write_text('max')
    probe = resources.Probe(proc=proc, cgroup=cgroup, pid=123)
    if broken:
        with pytest.raises(resources.Unavailable):
            probe.verify('web')
    else:
        assert probe.verify('web') == dict(allowed=True, role='web', memory_bytes=GIB, cpus=.5)


def test_cli_reports_explicit_denial_instead_of_a_success_on_pressure(monkeypatch, capsys):
    monkeypatch.setattr(resources.Probe, 'sample', lambda _self: sample(available_bytes=35 * 1024**2))
    monkeypatch.setattr('sys.argv', ['host_resources', 'check'])
    assert resources.main() == 75
    result = json.loads(capsys.readouterr().out)
    assert result['allowed'] is False and result['reason'] == 'RESOURCE_PRESSURE_MEMORY'
