"""Pick a bounded budget once per full runtime replacement, never on a UI request."""
import json
import os
from pathlib import Path
import tempfile
import time

from app.diagnostic_host import postgres_interval
from app.postgres_profile import DISABLE

# Keep the decision OUTSIDE the worker-writable status mount.
DECISION = Path('/run/raijin-postgres-budget.json')
HISTORY = Path('/run/raijin-data-migration/status-history.json')
EVIDENCE = Path('/run/raijin-postgres-budget-evidence.json')
BASE = dict(cpu=False, memory=False, vacuum=False, analyze=False)
LOOKBACK_SECONDS = 3600


def _choose_window(history, now, boot_id):
    """Require 10 consecutive fresh intervals; missing evidence never grants capacity."""
    # The last tick may already see the database stopped during replacement.
    samples = history[-13:]
    while samples and not (samples[-1].get('container_evidence') or {}).get('postgres'):
        samples = samples[:-1]
    samples = samples[-11:]
    if len(samples) < 11 or not boot_id:
        return BASE
    throttled = pressure = vacuum = analyze = 0
    severe_run = 0
    burst = False
    previous = last = None
    for sample in samples:
        evidence = sample['container_evidence']
        resources = sample['resources']
        if (not sample['available'] or evidence['boot_id'] != boot_id or not 0 <= resources['cpu_percent'] < 55
                or not 0 <= resources['memory_percent'] < 60):
            return BASE
        row = next(c for c in evidence['containers'] if c['name'] == 'raijin-postgres')
        group = row['cgroup']
        if group['memory.events']['oom'] or group['memory.events']['oom_kill']:
            return BASE
        if previous is not None:
            delta = postgres_interval(previous, evidence)
            if not delta or not 40 <= delta['seconds'] <= 100 or not delta.get('cpu'):
                return BASE
            cpu = delta['cpu']
            vacuum += evidence['postgres'].get('dead_ratio', 0) >= .10
            analyze += evidence['postgres'].get('modified_ratio', 0) >= .05
            if cpu['nr_periods'] >= 100 and cpu['nr_throttled'] >= cpu['nr_periods'] * .10:
                throttled += 1
            # Sustained demand can also arrive as short, intense runs. Require
            # two consecutive intervals at high utilization of the base quota
            # with real time lost, not merely many tiny scheduling delays.
            cores = resources.get('cpu_count')
            quota = group.get('cpu.max')
            duration_us = delta['seconds'] * 1_000_000
            severe = (type(cores) is int and cores >= 16
                      and type(quota) in (int, float) and 0 < quota <= cores * .25
                      and quota == last.get('cpu.max')
                      and resources['cpu_percent'] < 35
                      and cpu['nr_periods'] >= 100
                      and cpu['nr_throttled'] >= cpu['nr_periods'] * .40
                      and cpu['throttled_usec'] >= duration_us * .08
                      and cpu['usage_usec'] >= duration_us * cores * .20 * .70)
            severe_run = severe_run + 1 if severe else 0
            burst |= severe_run >= 2
            if (group['memory.events']['max'] > last['memory.events']['max']
                    and group['memory.stat']['workingset_refault_file'] >
                    last['memory.stat']['workingset_refault_file'] and delta['blks_read'] > 0):
                pressure += 1
        previous, last = evidence, group
    if not 0 <= now - previous['postgres']['observed'] <= 180:
        return BASE
    return dict(cpu=throttled >= 6 or burst, memory=pressure >= 6, vacuum=vacuum >= 8, analyze=analyze >= 8)


def choose(history, now, boot_id, details=None):
    """Keep sustained pre-drain load visible without granting live adjustments."""
    samples = history[-120:]
    while samples and not (samples[-1].get('container_evidence') or {}).get('postgres'):
        samples = samples[:-1]
    if len(samples) < 11 or not boot_id:
        return BASE
    latest = samples[-1]
    evidence, resources = latest['container_evidence'], latest['resources']
    pg = evidence['postgres']
    group = next(c for c in evidence['containers'] if c['name'] == 'raijin-postgres')['cgroup']
    if (not latest['available'] or evidence['boot_id'] != boot_id
            or not 0 <= now-pg['observed'] <= 180
            or not 0 <= resources['cpu_percent'] < 55 or not 0 <= resources['memory_percent'] < 60
            or group['memory.events']['oom'] or group['memory.events']['oom_kill']):
        return BASE
    result = BASE.copy()
    if details is not None:
        details.update(latest_sample_at=pg['observed'], windows_evaluated=0, selected_windows={})
    for end in range(len(samples), 10, -1):
        window = samples[end-11:end]
        last = (window[-1].get('container_evidence') or {}).get('postgres')
        first = (window[0].get('container_evidence') or {}).get('postgres')
        if not last or not first or not 0 <= pg['observed']-last['observed'] <= LOOKBACK_SECONDS:
            continue
        if not 0 <= pg['observed']-first['observed'] <= LOOKBACK_SECONDS:
            continue
        if any(last.get(k) != pg.get(k) for k in ('started', 'reset', 'io_reset')):
            continue
        plan = _choose_window(window, last['observed'], boot_id)
        if details is not None:
            details['windows_evaluated'] += 1
        for key, value in plan.items():
            if value and not result[key] and details is not None:
                details['selected_windows'][key] = last['observed']
            result[key] |= value
    return result


def select(path=HISTORY, disable=DISABLE, details=None):
    if os.path.lexists(str(disable)):
        return BASE
    try:
        if path.is_symlink() or not path.is_file() or path.stat().st_size > 8 * 1024**2:
            return BASE
        with path.open(encoding='utf-8') as stream:
            history = json.loads(stream.read(8 * 1024**2))
        return choose(history, time.time(), Path('/proc/sys/kernel/random/boot_id').read_text().strip(), details)
    except (OSError, ValueError, TypeError, KeyError, AttributeError, StopIteration, OverflowError, RecursionError):
        return BASE


def current(path=DECISION):
    if not path.exists():
        return BASE
    value = json.loads(path.read_text(encoding='ascii'))
    if not isinstance(value, dict) or set(value) != set(BASE) or any(type(v) is not bool for v in value.values()):
        raise ValueError('Invalid PostgreSQL budget')
    return value


if __name__ == '__main__':
    details = {}
    plan = select(details=details)
    with tempfile.NamedTemporaryFile('w', dir=str(DECISION.parent), delete=False) as out:
        json.dump(plan, out)
    os.replace(out.name, str(DECISION))
    receipt = dict(protocol=1, evaluated_at=time.time(), lookback_seconds=LOOKBACK_SECONDS,
                   policy=plan, **details)
    with tempfile.NamedTemporaryFile('w', dir=str(EVIDENCE.parent), delete=False) as out:
        json.dump(receipt, out)
    os.replace(out.name, str(EVIDENCE))
    print('PostgreSQL budget:', plan)
