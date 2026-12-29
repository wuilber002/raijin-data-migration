"""Small host-side evidence; stdlib only, compatible with host Python 3.6.

Never inspect environment, mounts, command lines, credentials or inventory.
The API consumes only the resulting read-only file; it gets no Podman access.
"""
import datetime
import json
import math
import os
from pathlib import Path
import subprocess
import tempfile
import re

CONTAINERS = ('raijin-postgres', 'raijin-app', 'raijin-raikou-shin',
              'raijin-raikou-sei', 'raijin-raikou-ko', 'raijin-raikou-kai',
              'raijin-transfer-worker', 'raijin-raikou-kei')
FIELDS = {'name': '.Name', 'state': '.State.Status', 'started_at': '.State.StartedAt',
          'finished_at': '.State.FinishedAt', 'oom_killed': '.State.OOMKilled',
          'exit_code': '.State.ExitCode', 'pid': '.State.Pid',
          'restart_count': '.RestartCount', 'memory_limit_bytes': '.HostConfig.Memory',
          'memory_swap_limit_bytes': '.HostConfig.MemorySwap'}


def postgres_tuning_evidence(path=Path('/run/raijin-postgres-budget-evidence.json')):
    """Only a small fixed-schema receipt, never configuration or SQL text."""
    try:
        if path.is_symlink() or not path.is_file() or path.stat().st_size > 4096:
            raise ValueError('Decision unavailable')
        value = json.loads(path.read_text(encoding='ascii'))
        if (not isinstance(value, dict) or value.get('protocol') != 1
                or set(value)-{'protocol', 'evaluated_at', 'lookback_seconds', 'policy',
                              'latest_sample_at', 'windows_evaluated', 'selected_windows'}
                or set(value.get('policy', {})) != {'cpu', 'memory', 'vacuum', 'analyze'}
                or any(type(v) is not bool for v in value['policy'].values())):
            raise ValueError('Invalid decision')
        numbers = [value.get('evaluated_at')]
        if 'latest_sample_at' in value:
            numbers.append(value['latest_sample_at'])
        windows = value.get('selected_windows', {})
        if (value.get('lookback_seconds') != 3600 or not isinstance(windows, dict)
                or set(windows)-set(value['policy'])
                or type(value.get('windows_evaluated', 0)) is not int
                or not 0 <= value.get('windows_evaluated', 0) <= 120):
            raise ValueError('Invalid decision coverage')
        numbers.extend(windows.values())
        if any(type(number) not in (int, float) or not 0 <= number <= 2**53
               or (type(number) is float and not math.isfinite(number)) for number in numbers):
            raise ValueError('Invalid decision timestamp')
        return dict(available=True, **value)
    except (OSError, ValueError, TypeError, RecursionError):
        return dict(available=False, reason='POSTGRES_TUNING_EVIDENCE_UNAVAILABLE')


def kernel_memory_events(run):
    """Retain OOM + restart evidence even between timer samples.

    Never copy kernel messages: cpuset paths/arguments can carry user data.
    Keep only category, timestamp, PID, comm and memory counters.
    """
    try:
        result=run(['journalctl','--no-pager','--output=json','--since=-24h',
            '_TRANSPORT=kernel','--grep=Out of memory|oom-kill|Killed process','--lines=40'],
            stdout=subprocess.PIPE,stderr=subprocess.DEVNULL,timeout=2,check=False)
        if result.returncode or len(result.stdout)>131072:
            raise ValueError('Kernel evidence unavailable')
        rows=[]
        for line in result.stdout.decode('utf-8').splitlines()[-40:]:
            value=json.loads(line)
            if not isinstance(value,dict):
                continue
            message=value.get('MESSAGE','')
            if not isinstance(message,str):
                continue
            match=re.search(r'Killed process ([0-9]{1,10}) \(([A-Za-z0-9_.-]{1,32})\)',message)
            if not match:
                continue
            row=dict(event='OOM_KILL',pid=int(match[1]),process_name=match[2])
            stamp=value.get('__REALTIME_TIMESTAMP','')
            if isinstance(stamp,str) and re.fullmatch('[0-9]{1,18}',stamp):
                row['at']=datetime.datetime.fromtimestamp(int(stamp)/1000000,datetime.timezone.utc).isoformat()
            boot=value.get('_BOOT_ID','')
            if isinstance(boot,str) and re.fullmatch('[a-f0-9]{32}',boot):
                row['boot_id']=boot
            for key,number in re.findall(r'(total-vm|anon-rss|file-rss|shmem-rss):([0-9]{1,15})kB',message):
                row[key.replace('-','_')+'_bytes']=int(number)*1024
            rows.append(row)
        return dict(available=True,lookback_hours=24,limit=40,capped=len(result.stdout.splitlines())>=40,events=rows)
    except (OSError,ValueError,OverflowError,subprocess.TimeoutExpired):
        return dict(available=False,reason='KERNEL_OOM_EVIDENCE_UNAVAILABLE')


def read(path, cap=8192):
    with open(str(path), encoding='utf-8') as stream:
        value = stream.read(cap + 1)
    if len(value) > cap:
        raise ValueError('Evidence exceeds limit')
    return value.strip()


def process_memory(pid, proc=Path('/proc')):
    result = {}
    for line in read(proc / str(pid) / 'status').splitlines():
        key, _, value = line.partition(':')
        if key in ('VmRSS', 'VmSwap', 'VmHWM'):
            result[{'VmRSS':'rss_bytes', 'VmSwap':'swap_bytes', 'VmHWM':'peak_rss_bytes'}[key]] = int(value.split()[0]) * 1024
        elif key == 'Threads':
            result['threads'] = int(value)
    # A PID alone can be reused. Retain boot ID + start ticks to identify it.
    stat = read(proc / str(pid) / 'stat').rsplit(')', 1)[1].split()
    result['start_ticks'] = int(stat[19])
    return result


def cgroup_memory(pid, proc=Path('/proc'), root=Path('/sys/fs/cgroup')):
    path = next((line[3:] for line in read(proc / str(pid) / 'cgroup').splitlines()
                 if line.startswith('0::')), None)
    if path is None:
        return {'available': False, 'reason': 'CGROUP_V2_UNAVAILABLE'}
    target = (root / path.lstrip('/')).resolve()
    if root.resolve() not in target.parents and target != root.resolve():
        raise ValueError('Invalid cgroup path')
    result = {'available': True}
    for filename in ('memory.current', 'memory.peak', 'memory.max', 'memory.swap.current', 'memory.swap.max'):
        try:
            value = read(target / filename, 128)
            result[filename] = value if value == 'max' else int(value)
        except (OSError, ValueError):
            result[filename] = None
    try:
        result['memory.events'] = {key: int(value) for key, value in
            (line.split() for line in read(target / 'memory.events').splitlines())
            if key in ('low', 'high', 'max', 'oom', 'oom_kill', 'oom_group_kill')}
    except (OSError, ValueError):
        result['memory.events'] = None
    for filename, allowed in (
        ('cpu.stat', ('usage_usec', 'nr_periods', 'nr_throttled', 'throttled_usec')),
        ('memory.stat', ('anon', 'file', 'shmem', 'inactive_file', 'active_file',
                         'workingset_refault_file')),
    ):
        try:
            result[filename] = {key: int(value) for key, value in
                (line.split() for line in read(target / filename).splitlines()) if key in allowed}
        except (OSError, ValueError):
            result[filename] = None
    try:
        quota, period = read(target / 'cpu.max', 128).split()
        result['cpu.max'] = None if quota == 'max' else int(quota) / int(period)
    except (OSError, ValueError, ZeroDivisionError):
        result['cpu.max'] = None
    return result


def snapshot(run=subprocess.run, proc=Path('/proc'), cgroups=Path('/sys/fs/cgroup')):
    now = datetime.datetime.now(datetime.timezone.utc)
    evidence = {'available': True, 'generated_at': now.isoformat(),
                'local_time': now.astimezone().isoformat(), 'containers': [], 'errors': {}}
    evidence['kernel_memory_events']=kernel_memory_events(run)
    evidence['postgres_tuning']=postgres_tuning_evidence()
    try:
        clock = run(['timedatectl', 'show', '--property=Timezone', '--property=NTPSynchronized',
                     '--property=NTP'], stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
                     timeout=1, check=False)
        if clock.returncode or len(clock.stdout)>1024:
            raise ValueError('Clock probe unavailable')
        evidence['clock'] = {key: value for key,value in
            (line.split('=',1) for line in clock.stdout.decode('utf-8').splitlines() if '=' in line)
            if key in ('Timezone','NTPSynchronized','NTP')}
    except (OSError, ValueError, subprocess.TimeoutExpired):
        evidence['errors']['clock'] = 'CLOCK_PROBE_UNAVAILABLE'
    for field, path in (('boot_id', proc/'sys/kernel/random/boot_id'), ('uptime_seconds', proc/'uptime')):
        try:
            value = read(path, 256)
            evidence[field] = float(value.split()[0]) if field == 'uptime_seconds' else value
        except (OSError, ValueError):
            evidence['errors'][field] = 'UNAVAILABLE'
    try:
        evidence['swap'] = {line.split(':')[0]: int(line.split()[1])*1024
            for line in read(proc/'meminfo').splitlines() if line.startswith(('SwapTotal:', 'SwapFree:'))}
    except (OSError, ValueError):
        evidence['errors']['swap'] = 'UNAVAILABLE'
    evidence['pressure'] = {}
    for kind in ('cpu', 'memory', 'io'):
        try:
            evidence['pressure'][kind] = read(proc/'pressure'/kind, 1024)
        except OSError:
            evidence['pressure'][kind] = None
    # One invocation, one fixed list, no shell; only the named scalar fields.
    template = '{' + ','.join('"%s":{{json %s}}' % pair for pair in FIELDS.items()) + '}'
    try:
        result = run(['podman', 'inspect', '--format', template, *CONTAINERS],
                     stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, timeout=4, check=False)
        if len(result.stdout) > 32768:
            raise ValueError('Container evidence exceeds limit')
        for line in result.stdout.decode('utf-8').splitlines():
            row = json.loads(line)
            row['name'] = row['name'].lstrip('/')
            if row['name'] not in CONTAINERS:
                continue
            pid = row.get('pid')
            if type(pid) is int and pid > 0:
                for key, collect in (('process', lambda: process_memory(pid, proc)),
                                     ('cgroup', lambda: cgroup_memory(pid, proc, cgroups))):
                    try:
                        row[key] = collect()
                    except (OSError, ValueError, IndexError):
                        row[key] = {'available': False, 'reason': 'PROCESS_ENDED_OR_UNREADABLE'}
            evidence['containers'].append(row)
        if result.returncode:
            evidence['errors']['containers'] = 'SOME_CONTAINERS_UNAVAILABLE'
    except (OSError, ValueError, subprocess.TimeoutExpired):
        evidence['errors']['containers'] = 'CONTAINER_PROBE_UNAVAILABLE'
    evidence['partial'] = bool(evidence['errors'])
    return evidence


COUNTERS = ('blks_read', 'blks_hit', 'temp_files', 'temp_bytes', 'deadlocks',
            'xact_commit', 'xact_rollback', 'io_reads', 'io_evictions', 'bulk_reads')


def postgres_sample(run=subprocess.run):
    """One bounded statistics read per host timer tick; never scan user tables."""
    sql = """
        SELECT row_to_json(t) FROM (
          SELECT extract(epoch from pg_postmaster_start_time()) AS started,
                 extract(epoch from clock_timestamp()) AS observed,
                 extract(epoch from stats_reset) AS reset, blks_read, blks_hit,
                 temp_files, temp_bytes, deadlocks, xact_commit, xact_rollback,
                 io.*, churn.*
          FROM pg_stat_database CROSS JOIN (
            SELECT sum(reads) AS io_reads, sum(evictions) AS io_evictions,
                   sum(reads) FILTER (WHERE context='bulkread') AS bulk_reads,
                   extract(epoch from max(stats_reset)) AS io_reset
            FROM pg_stat_io WHERE object='relation'
          ) io CROSS JOIN (
            SELECT coalesce(max(n_dead_tup::float8 / n_live_tup), 0) AS dead_ratio,
                   coalesce(max(n_mod_since_analyze::float8 / n_live_tup), 0) AS modified_ratio
            FROM pg_stat_user_tables
            WHERE schemaname='public' AND n_live_tup >= 1000000
              AND relname IN ('objects','transfer_queue_items','console_read_facts',
                              'console_read_contributions','console_inventory_live')
          ) churn WHERE datname=current_database()
        ) t
    """
    try:
        result = run(['podman', 'exec', '-e',
                      'PGOPTIONS=-c statement_timeout=1000 -c default_transaction_read_only=on',
                      'raijin-postgres', 'psql', '-X', '-U', 'migration', '-d', 'migration', '-Atqc', sql],
                     stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, timeout=3, check=True)
        if len(result.stdout) > 2048:
            return None
        row = json.loads(result.stdout.decode('ascii'))
        fields = COUNTERS + ('started', 'observed', 'reset', 'io_reset', 'dead_ratio', 'modified_ratio')
        if not isinstance(row, dict) or any(type(row.get(k)) not in (int, float)
                and not (k in ('reset', 'io_reset') and row.get(k) is None) for k in fields):
            return None
        return {k: row.get(k) for k in fields}
    except (OSError, ValueError, subprocess.SubprocessError):
        return None


def postgres_interval(before, after):
    """Database counters are local; pg_stat_io is cluster-wide. Skip discontinuities."""
    try:
        a, b = before['postgres'], after['postgres']
        seconds = b['observed'] - a['observed']
        if not 0 < seconds <= 150 or any(a[k] != b[k] for k in ('started', 'reset', 'io_reset')):
            return None
        delta = {k: b[k] - a[k] for k in COUNTERS}
        if min(delta.values()) < 0:
            return None
    except (TypeError, KeyError):
        return None
    delta['seconds'] = round(seconds, 3)
    try:
        old, new = [next(c for c in sample['containers'] if c['name'] == 'raijin-postgres')
                    for sample in (before, after)]
        if before['boot_id'] == after['boot_id'] and old['started_at'] == new['started_at']:
            cpu = {k: new['cgroup']['cpu.stat'][k] - old['cgroup']['cpu.stat'][k]
                   for k in ('usage_usec', 'nr_periods', 'nr_throttled', 'throttled_usec')}
            if min(cpu.values()) >= 0:
                delta['cpu'] = cpu
    except (KeyError, TypeError, StopIteration):
        pass
    return delta


def main():
    import sys
    output = Path(sys.argv[1])
    temporary = None
    try:
        with tempfile.NamedTemporaryFile(mode='w', encoding='utf-8', prefix='runtime-diagnostics.',
                dir=str(output.parent), delete=False) as stream:
            temporary = Path(stream.name)
            evidence = snapshot()
            evidence['postgres'] = postgres_sample()
            if __package__:
                from app import process_uptime
            else:
                import process_uptime
            evidence['process_uptimes'] = process_uptime.collect(evidence)
            json.dump(evidence, stream, separators=(',', ':'))
        os.chmod(str(temporary), 0o644)
        os.replace(str(temporary), str(output))
    finally:
        try:
            if temporary is not None:
                temporary.unlink()
        except FileNotFoundError:
            pass


if __name__ == '__main__':
    main()
