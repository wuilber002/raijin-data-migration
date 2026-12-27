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
BASE = dict(cpu=False, memory=False, vacuum=False, analyze=False)


def choose(history, now, boot_id):
    """Require 10 consecutive fresh intervals; missing evidence never grants capacity."""
    # The last tick may already see the database stopped during replacement.
    samples = history[-13:]
    while samples and not (samples[-1].get('container_evidence') or {}).get('postgres'):
        samples = samples[:-1]
    samples = samples[-11:]
    if len(samples) < 11 or not boot_id:
        return BASE
    throttled = pressure = vacuum = analyze = 0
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
            if (group['memory.events']['max'] > last['memory.events']['max']
                    and group['memory.stat']['workingset_refault_file'] >
                    last['memory.stat']['workingset_refault_file'] and delta['blks_read'] > 0):
                pressure += 1
        previous, last = evidence, group
    if not 0 <= now - previous['postgres']['observed'] <= 180:
        return BASE
    return dict(cpu=throttled >= 6, memory=pressure >= 6, vacuum=vacuum >= 8, analyze=analyze >= 8)


def select(path=HISTORY, disable=DISABLE):
    if os.path.lexists(str(disable)):
        return BASE
    try:
        if path.is_symlink() or not path.is_file() or path.stat().st_size > 8 * 1024**2:
            return BASE
        with path.open(encoding='utf-8') as stream:
            history = json.loads(stream.read(8 * 1024**2))
        return choose(history, time.time(), Path('/proc/sys/kernel/random/boot_id').read_text().strip())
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
    plan = select()
    with tempfile.NamedTemporaryFile('w', dir=str(DECISION.parent), delete=False) as out:
        json.dump(plan, out)
    os.replace(out.name, str(DECISION))
    print('PostgreSQL budget:', plan)
