"""Small Linux resource probes and validated service budgets, without DB/cloud.

Hard container limits and cooperative admission are complementary. A probe
cannot prevent allocations in another process; an unavailable probe must not
be treated as proof that a heavy operation is safe to start.
"""
from collections import namedtuple
import json
import math
import os
from pathlib import Path
from app import postgres_rebalance

MIB = 1024**2
GIB = 1024**3
# Sum includes the optional exporter and maintenance-only image construction.
# Keep at least10% entirely outside these service ceilings; no shared unlimited
# API/discovery pool may consume the database/OS/SSH reserve.
# Extraction redistributes controller/build ceilings; it does not consume the
# OS reserve or reduce PostgreSQL/transfer budgets.
MEMORY_PERCENT = dict(postgres=28, transfer=20, web=8, controller=6, statistics=4,
                      restore=4, discovery=4, audit=4, export=4, build=8)
CPU_PERCENT = dict(postgres=20, transfer=25, web=7.5, controller=5, statistics=7.5,
                   restore=5, discovery=5, audit=5, export=5, build=5)


class Unavailable(RuntimeError):
    """No safe resource/admission conclusion is available."""


class Snapshot(namedtuple('_Snapshot', 'total_bytes available_bytes swap_total_bytes swap_free_bytes '
                          'own_limit_bytes own_used_bytes load_ratio io_wait_ratio')):
    # The host launcher uses the distribution's Python, not the container's
    # Python3.12. Keep this stdlib-only module compatible with Python3.6+.
    __slots__ = ()

    def __new__(cls, total_bytes, available_bytes, swap_total_bytes=0, swap_free_bytes=0,
                own_limit_bytes=None, own_used_bytes=None, load_ratio=0.0, io_wait_ratio=None):
        value = super(Snapshot, cls).__new__(cls, total_bytes, available_bytes, swap_total_bytes,
            swap_free_bytes, own_limit_bytes, own_used_bytes, load_ratio, io_wait_ratio)
        value._validate()
        return value

    def _validate(self):
        values = (self.total_bytes, self.available_bytes, self.swap_total_bytes, self.swap_free_bytes)
        if (any(type(value) is not int or value < 0 for value in values) or not self.total_bytes
                or self.available_bytes > self.total_bytes or self.swap_free_bytes > self.swap_total_bytes
                or (self.own_limit_bytes is None) != (self.own_used_bytes is None)
                or self.own_limit_bytes is not None and (type(self.own_limit_bytes) is not int
                    or self.own_limit_bytes <= 0 or type(self.own_used_bytes) is not int or self.own_used_bytes < 0)
                or not math.isfinite(self.load_ratio) or self.load_ratio < 0
                or self.io_wait_ratio is not None and (not math.isfinite(self.io_wait_ratio)
                    or not 0 <= self.io_wait_ratio <= 1)):
            raise Unavailable('RESOURCE_TELEMETRY_INVALID')

    @property
    def memory_headroom_bytes(self):
        own = max(0, self.own_limit_bytes - self.own_used_bytes) if self.own_limit_bytes is not None else self.available_bytes
        return min(self.available_bytes, own)


def pressure(value, *, resuming=False):
    """Hysteresis avoids repeatedly admitting work around the low watermark.

    Full swap alone is not pressure: cold swapped pages may remain after the
    original memory consumer has gone. Combine it with low available RAM.
    """
    if not isinstance(value, Snapshot):
        raise Unavailable('RESOURCE_TELEMETRY_UNAVAILABLE')
    floor = max((768 if resuming else 512) * MIB, int(value.total_bytes * (.20 if resuming else .10)))
    if value.available_bytes < floor:
        return 'RESOURCE_PRESSURE_MEMORY'
    if (value.swap_total_bytes and value.swap_free_bytes < value.swap_total_bytes * .15
            and value.available_bytes < value.total_bytes * .25):
        return 'RESOURCE_PRESSURE_SWAP'
    if (value.own_limit_bytes is not None and value.own_limit_bytes - value.own_used_bytes
            < value.own_limit_bytes * (.25 if resuming else .15)):
        return 'RESOURCE_PRESSURE_CONTAINER_MEMORY'
    if value.load_ratio >= (.75 if resuming else .95):
        return 'RESOURCE_PRESSURE_LOAD'
    if value.io_wait_ratio is not None and value.io_wait_ratio >= (.20 if resuming else .35):
        return 'RESOURCE_PRESSURE_IO'
    return None


def _number(path):
    raw = path.read_text(encoding='ascii').strip()
    if raw == 'max':
        return None
    if not raw.isdecimal() or len(raw) > 20:
        raise Unavailable('RESOURCE_CGROUP_INVALID')
    value = int(raw)
    # v1 uses a near-int64 sentinel for no finite memory ceiling.
    return value if value < 2**60 else None


class Probe:
    """One fixed-size sample; optional PSI is not required on older kernels."""
    def __init__(self, *, proc=Path('/proc'), cgroup=Path('/sys/fs/cgroup'), pid='self'):
        self.proc, self.cgroup, self.previous_cpu = Path(proc), Path(cgroup), None
        self.pid = str(pid)
        if self.pid != 'self' and (not self.pid.isdecimal() or int(self.pid) < 1):
            raise Unavailable('RESOURCE_PID_INVALID')

    def controller_paths(self, controller):
        """Resolve host-visible v1/v2 process cgroups, also inside private ns."""
        nested = []
        try:
            with (self.proc / self.pid / 'cgroup').open(encoding='ascii') as stream:
                raw = stream.read(65536)
            for line in raw.splitlines():
                _hierarchy, controllers, group = line.split(':', 2)
                parts = Path(group.lstrip('/')).parts
                if '..' in parts:
                    raise Unavailable('RESOURCE_CGROUP_INVALID')
                if not controllers:
                    nested.append((2, self.cgroup.joinpath(*parts)))
                elif controller in controllers.split(','):
                    nested.append((1, (self.cgroup / controller).joinpath(*parts)))
                    if controller == 'cpu':
                        nested.append((1, (self.cgroup / 'cpu,cpuacct').joinpath(*parts)))
        except (OSError, ValueError):
            pass
        # Private cgroup namespaces expose the current controller as root.
        fallback = [(2, self.cgroup), (1, self.cgroup / controller)]
        if controller == 'cpu':
            fallback.append((1, self.cgroup / 'cpu,cpuacct'))
        return nested + fallback

    def verify(self, role):
        sample = self.sample()
        budget = service_budgets(sample.total_bytes, max(1, os.cpu_count() or 1),
                                 postgres_rebalance.current())[role]
        result = self.verify_budget(budget, sample=sample)
        result['role'] = role
        return result

    def verify_budget(self, budget, *, sample=None):
        sample = self.sample() if sample is None else sample
        if sample.own_limit_bytes is None or not 0 < sample.own_limit_bytes <= budget['memory_bytes']:
            raise Unavailable('RESOURCE_MEMORY_LIMIT_NOT_ENFORCED')
        swap_ok = False
        for version, path in self.controller_paths('memory'):
            limit = path / ('memory.max' if version == 2 else 'memory.limit_in_bytes')
            if not limit.exists():
                continue
            swap = _number(path / ('memory.swap.max' if version == 2 else 'memory.memsw.limit_in_bytes'))
            swap_ok = swap is not None and (swap == 0 if version == 2 else swap <= sample.own_limit_bytes)
            break
        if not swap_ok:
            raise Unavailable('RESOURCE_SWAP_LIMIT_NOT_ENFORCED')
        for version, path in self.controller_paths('cpu'):
            try:
                if version == 2:
                    quota, period = (path / 'cpu.max').read_text(encoding='ascii').split()
                else:
                    quota = (path / 'cpu.cfs_quota_us').read_text(encoding='ascii').strip()
                    period = (path / 'cpu.cfs_period_us').read_text(encoding='ascii').strip()
                if not quota.isdecimal() or not period.isdecimal() or int(period) <= 0:
                    raise Unavailable('RESOURCE_CPU_LIMIT_NOT_ENFORCED')
                actual = int(quota) / int(period)
                if not 0 < actual <= budget['cpus'] + .00001:
                    raise Unavailable('RESOURCE_CPU_LIMIT_NOT_ENFORCED')
                return dict(allowed=True, memory_bytes=sample.own_limit_bytes, cpus=actual)
            except FileNotFoundError:
                continue
        raise Unavailable('RESOURCE_CPU_LIMIT_NOT_ENFORCED')

    def sample(self):
        try:
            with (self.proc / 'meminfo').open(encoding='ascii') as stream:
                raw = stream.read(65536)
            fields = dict(line.split(':', 1) for line in raw.splitlines() if ':' in line)
            def kib(name):
                tokens = fields[name].split()
                if len(tokens) != 2 or tokens[1] != 'kB' or not tokens[0].isdecimal():
                    raise ValueError('Invalid meminfo')
                return int(tokens[0]) * 1024
            total, available, swap, swap_free = (kib(name) for name in ('MemTotal', 'MemAvailable', 'SwapTotal', 'SwapFree'))
            own_limit = own_used = None
            candidates = [(path / ('memory.max' if version == 2 else 'memory.limit_in_bytes'),
                           path / ('memory.current' if version == 2 else 'memory.usage_in_bytes'))
                          for version, path in self.controller_paths('memory')]
            for limit_file, usage_file in candidates:
                if limit_file.exists():
                    own_limit = _number(limit_file)
                    own_used = _number(usage_file) if own_limit is not None else None
                    if own_limit is not None and own_used is None:
                        raise ValueError('Invalid cgroup usage')
                    break
            io_wait = None
            try:
                with (self.proc / 'stat').open(encoding='ascii') as stream:
                    cpu = stream.readline(4096).split()
                # guest/guest_nice are already accounted in user/nice.
                ticks = [int(value) for value in cpu[1:9]]
                if cpu[0] != 'cpu' or len(ticks) < 5 or any(value < 0 for value in ticks):
                    raise ValueError('Invalid CPU counters')
                current = (sum(ticks), ticks[4])
                if self.previous_cpu is not None:
                    elapsed = current[0] - self.previous_cpu[0]
                    waiting = current[1] - self.previous_cpu[1]
                    if elapsed > 0 and 0 <= waiting <= elapsed:
                        io_wait = waiting / elapsed
                self.previous_cpu = current
            except (OSError, ValueError, IndexError):
                self.previous_cpu = None
            try:
                load = os.getloadavg()[0] / max(1, os.cpu_count() or 1)
            except (AttributeError, OSError):
                load = 0.0
            return Snapshot(total, available, swap, swap_free, own_limit, own_used, load, io_wait)
        except (OSError, ValueError, KeyError, IndexError, OverflowError) as error:
            raise Unavailable('RESOURCE_TELEMETRY_UNAVAILABLE') from error


def service_budgets(total_bytes, cpus, rebalance=None):
    """Finite ceilings, not promises of capacity or a host configuration write."""
    if (type(total_bytes) is not int or total_bytes < 8 * GIB or type(cpus) is not int or cpus < 1):
        raise Unavailable('RESOURCE_HOST_TOO_SMALL_FOR_DEFAULT_PROFILE')
    memory, cpu = MEMORY_PERCENT.copy(), CPU_PERCENT.copy()
    if rebalance and total_bytes >= 28 * GIB and cpus >= 16:
        if rebalance['cpu']:
            cpu.update(postgres=25, build=2.5, export=2.5)
        if rebalance['memory']:
            memory.update(postgres=30, build=6)
    return {role: dict(memory_bytes=int(total_bytes * percentage // 100 // MIB) * MIB,
                       cpus=math.floor(cpus * cpu[role] * 100) / 10000)
            for role, percentage in memory.items()}


def podman_arguments(budget, *, building=False):
    # memory-swap equals memory: a single growing service cannot exhaust the
    # host's swap too. Unsupported cgroup limits must fail startup, not vanish.
    if building:
        # Buildah requires memory+swap strictly greater than memory. Permit
        # only one extra MiB, not its default doubling or unlimited swap.
        return ['--memory', str(budget['memory_bytes']), '--memory-swap', str(budget['memory_bytes'] + MIB),
                '--cpu-period', '100000', '--cpu-quota', str(max(1000, int(budget['cpus'] * 100000)))]
    return ['--memory', str(budget['memory_bytes']), '--memory-swap', str(budget['memory_bytes']),
            '--cpus', str(budget['cpus'])]


def main():
    import argparse
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('action', choices=('budgets', 'check', 'verify'))
    parser.add_argument('--role', choices=tuple(MEMORY_PERCENT))
    parser.add_argument('--building', action='store_true')
    parser.add_argument('--pid', default='self')
    args = parser.parse_args()
    try:
        probe = Probe(pid=args.pid)
        if args.action == 'verify':
            if args.role is None:
                raise Unavailable('RESOURCE_ROLE_REQUIRED')
            print(json.dumps(probe.verify(args.role)))
            return 0
        sample = probe.sample()
        if args.action == 'budgets':
            plans = service_budgets(sample.total_bytes, max(1, os.cpu_count() or 1),
                                    postgres_rebalance.current())
            print(json.dumps(plans if args.role is None else podman_arguments(plans[args.role], building=args.building)))
        else:
            reason = pressure(sample, resuming=True)
            print(json.dumps(dict(allowed=reason is None, reason=reason, snapshot=sample._asdict())))
            return 75 if reason else 0
    except (Unavailable, OSError, ValueError) as error:
        print(json.dumps(dict(allowed=False, reason=str(error))))
        return 75
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
