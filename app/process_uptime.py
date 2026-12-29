"""Bounded host-prepared process clocks; stdlib-only on Python 3.6 hosts."""
from datetime import datetime, timedelta, timezone
import json
import math
import re
import subprocess
import time

CONTAINERS = (
    ('raikou_shin_worker', 'raijin-raikou-shin'),
    ('raikou_sei_worker', 'raijin-raikou-sei'),
    ('raikou_ko_worker', 'raijin-raikou-ko'),
    ('raikou_kai_worker', 'raijin-raikou-kai'),
    ('raikou_kei_worker', 'raijin-raikou-kei'),
    ('transfer_worker', 'raijin-transfer-worker'),
    ('postgres_container', 'raijin-postgres'),
    ('app_container', 'raijin-app'),
)
UNITS = (
    ('migration_systemd', 'raijin-data-migration.service'),
    ('postgres_backup_timer', 'raijin-backup-postgres.timer'),
    ('platform_status_timer', 'raijin-platform-status.timer'),
)
IDS = tuple(key for key, _ in CONTAINERS+UNITS)
MAX_SECONDS = 366*86400*10000


def timestamp(value):
    """Accept Podman nanoseconds/UTC offsets without third-party date parsers."""
    if not isinstance(value, str) or len(value) > 64:
        return None
    match = re.fullmatch(r'(\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d)(?:\.(\d{1,9}))?(Z|[+-]\d\d:\d\d)', value)
    if not match:
        return None
    try:
        offset = match[3]
        zone = timezone.utc if offset == 'Z' else timezone(timedelta(
            minutes=(int(offset[1:3])*60+int(offset[4:]))*(1 if offset[0] == '+' else -1)))
        parsed = datetime.strptime(match[1], '%Y-%m-%dT%H:%M:%S').replace(
            microsecond=int((match[2] or '').ljust(6, '0')[:6]), tzinfo=zone).astimezone(timezone.utc)
        return parsed if parsed.year >= 1970 else None
    except ValueError:
        return None


def _number(value):
    return type(value) in (int, float) and 0 <= value <= MAX_SECONDS and math.isfinite(value)


def _row(key, state='unknown', seconds=None, started=None, basis='container', instance=None):
    return dict(id=key, state=state, seconds=seconds, started_at=started,
                basis=basis, instance=instance)


def collect(evidence, *, run=subprocess.run, now=None, monotonic=None):
    """Reuse one persisted container probe, plus one fixed systemd query."""
    now = now or datetime.now(timezone.utc)
    monotonic = time.monotonic() if monotonic is None else monotonic
    containers = {row.get('name'): row for row in evidence.get('containers', [])[:16] if isinstance(row, dict)}
    rows = []
    for key, name in CONTAINERS:
        raw = containers.get(name, {})
        row = _row(key)
        state = raw.get('state')
        if state in ('exited', 'stopped', 'created', 'dead'):
            row = _row(key, 'stopped')
        elif state == 'running':
            started = timestamp(raw.get('started_at'))
            seconds = (now-started).total_seconds() if started else None
            if _number(seconds):
                stamp = started.isoformat()
                row = _row(key, 'running', int(seconds), stamp, instance=stamp)
        if key == 'postgres_container':
            # A container can outlive a PostgreSQL postmaster restart. Missing
            # server evidence must not replace its precise clock with an older
            # container start and conceal that restart.
            if row['state'] != 'stopped':
                row = _row(key, basis='postgres')
            epoch = (evidence.get('postgres') or {}).get('started')
            if type(epoch) in (int, float) and 0 < epoch <= now.timestamp() and math.isfinite(epoch):
                started = datetime.fromtimestamp(epoch, timezone.utc)
                seconds = (now-started).total_seconds()
                if _number(seconds):
                    stamp = started.isoformat()
                    row = _row(key, 'running', int(seconds), stamp, 'postgres', stamp)
        rows.append(row)
    units = {}
    try:
        result = run(['systemctl', 'show', '--property=Id', '--property=ActiveState',
            '--property=ActiveEnterTimestampMonotonic', *[name for _, name in UNITS]],
            stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, timeout=2, check=False)
        if result.returncode or len(result.stdout) > 8192:
            raise ValueError('Unit clocks unavailable')
        for block in result.stdout.decode('ascii').split('\n\n'):
            values = dict(line.split('=', 1) for line in block.splitlines() if '=' in line)
            if values.get('Id') in dict(UNITS).values():
                units[values['Id']] = values
    except (OSError, ValueError, subprocess.TimeoutExpired):
        pass
    for key, name in UNITS:
        raw = units.get(name, {})
        row = _row(key, basis='unit')
        if raw.get('ActiveState') in ('inactive', 'failed'):
            row = _row(key, 'stopped', basis='unit')
        elif raw.get('ActiveState') == 'active':
            start = raw.get('ActiveEnterTimestampMonotonic', '')
            if start.isdecimal() and 0 < len(start) <= 20:
                age = monotonic-int(start)/1000000
                if _number(age) and int(start) > 0:
                    row = _row(key, 'running', int(age), basis='unit', instance=start)
        rows.append(row)
    return dict(protocol=1, observed_at=now.isoformat(), boot_id=evidence.get('boot_id'), items=rows)


def read_snapshot(path, *, now, max_age=180):
    """Only deserialize a bounded, prepared envelope; never probe on HTTP."""
    try:
        with path.open(encoding='utf-8') as stream:
            raw = stream.read(262145)
        if len(raw) > 262144:
            return None
        host = json.loads(raw)
        value = host['process_uptimes']
        observed = timestamp(value['observed_at'])
        if value.get('protocol') != 1 or observed is None:
            return None
        age = (now-observed).total_seconds()
        if age < -5 or not isinstance(value.get('items'), list) or len(value['items']) != len(IDS):
            return None
        rows = []
        for row in value['items']:
            if (not isinstance(row, dict) or row.get('id') not in IDS
                    or row.get('state') not in ('running', 'stopped', 'unknown')
                    or row.get('basis') not in ('container', 'postgres', 'unit')
                    or (row.get('seconds') is not None and (
                        type(row['seconds']) is not int or not _number(row['seconds'])))
                    or (row['state'] == 'running' and (
                        row.get('seconds') is None or not row.get('instance')))
                    or (row['state'] != 'running' and row.get('seconds') is not None)
                    or (row.get('started_at') is not None and timestamp(row['started_at']) is None)
                    or (row.get('instance') is not None and (
                        not isinstance(row['instance'], str) or len(row['instance']) > 64))):
                return None
            rows.append({key: row.get(key) for key in ('id', 'state', 'seconds', 'started_at', 'basis', 'instance')})
        if len({row['id'] for row in rows}) != len(IDS):
            return None
        boot = value.get('boot_id')
        if boot is not None and (not isinstance(boot, str) or len(boot) > 64):
            return None
        return dict(protocol=1, observed_at=observed.isoformat(), age_seconds=max(0, int(age)),
            valid_for_seconds=max_age, stale=age > max_age, boot_id=boot, items=rows)
    except (OSError, ValueError, TypeError, KeyError, AttributeError, RecursionError, OverflowError):
        return None
