"""Managed PostgreSQL startup policy. Standard library only (host Python 3.6+)."""
import os
from pathlib import Path
import re
import sys

MIB = 1024 ** 2
DISABLE = Path('/etc/raijin-data-migration/postgres-tuning.disabled')


def settings(limit):
    if type(limit) is not int or limit < 2048 * MIB:
        raise ValueError('Invalid PostgreSQL memory ceiling')
    # Reserve at least 75% for file cache, sessions, WAL and background jobs.
    buffers = min(3072, limit // (4 * 256 * MIB) * 256)
    return dict(shared_buffers='%dMB' % buffers,
                effective_cache_size='%dMB' % (buffers * 3),
                maintenance_work_mem='128MB' if buffers >= 2048 else '64MB',
                autovacuum_work_mem='64MB',
                shared_preload_libraries='pg_stat_statements')


def managed_settings(limit, data, disable=DISABLE, policy=None):
    """Leave existing DBA overrides alone; never parse include trees or copy their contents."""
    values = settings(limit)
    if os.path.lexists(str(disable)):
        return {}
    if policy and limit >= 7 * 1024 * MIB:
        if policy['vacuum']:
            values['autovacuum_vacuum_scale_factor'] = '0.10'
        if policy['analyze']:
            values['autovacuum_analyze_scale_factor'] = '0.05'
    for name in ('postgresql.conf', 'postgresql.auto.conf'):
        path = data / name
        if not os.path.lexists(str(path)):
            continue
        if path.is_symlink() or not path.is_file() or path.stat().st_size > MIB:
            return {}
        for line in path.read_text(encoding='utf-8', errors='replace').splitlines():
            match = re.match(r'\s*([a-zA-Z_]+)\b', line)
            if not match:
                continue
            key = match[1].lower()
            if key.startswith('include'):
                return {}
            # initdb on the managed PostgreSQL image normally writes 128MB.
            if key == 'shared_buffers' and name == 'postgresql.conf' and re.fullmatch(
                    r'\s*shared_buffers\s*=\s*128MB\s*', line.split('#')[0], re.I):
                continue
            if key in ('shared_buffers', 'effective_cache_size', 'maintenance_work_mem',
                       'autovacuum_work_mem'):
                return {}
            values.pop(key, None)
    return values


if __name__ == '__main__':
    from app.postgres_rebalance import current
    for key, value in managed_settings(int(sys.argv[1]), Path(sys.argv[2]), policy=current()).items():
        print('%s=%s' % (key, value))
