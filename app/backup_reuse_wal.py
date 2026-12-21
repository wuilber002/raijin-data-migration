"""Conservative PostgreSQL 16 WAL verifier for a single host maintenance window.

Only the successful exit of pg_waldump over the *complete* interval is evidence.
Never log or persist decoded WAL. Unknown operations force a new pg_dump.
"""
import re
import subprocess
import tempfile

MAX_WAL = 64 * 1024 * 1024
MAX_OUTPUT = 128 * 1024 * 1024
_RECORD = re.compile(
    rb'rmgr: (\w+) +len \(rec/tot\): +\d+/ *\d+, tx: +\d+, lsn: ([A-F0-9]+/[A-F0-9]+), '
    rb'prev ([A-F0-9]+/[A-F0-9]+), desc: ([A-Z0-9_+]+)\b')
_REL = re.compile(rb'blkref #\d+: rel (\d+/\d+/\d+) ')
# A commit alone cannot change a permanent table: guard against preexisting
# transactions at the opening fence. Heap changes are checked separately.
_PASSIVE = {
    b'Transaction': {b'COMMIT', b'ABORT'},
    b'Standby': {b'RUNNING_XACTS', b'LOCK', b'INVALIDATIONS'},
    b'XLOG': {b'CHECKPOINT_ONLINE', b'FPI_FOR_HINT', b'SWITCH'},
    b'Heap': {b'LOCK'},
    b'Heap2': {b'PRUNE', b'VACUUM', b'VISIBLE', b'LOCK_UPDATED', b'FREEZE_PAGE'},
}


def position(lsn):
    if not re.fullmatch(r'[0-9A-F]{1,8}/[0-9A-F]{1,8}', lsn):
        raise ValueError('Invalid WAL position')
    high, low = lsn.split('/')
    return (int(high, 16) << 32) + int(low, 16)


def unchanged(lines, start, end, allowed):
    """Validate chaining as well as relation identities; no partial successes."""
    first, stop = position(start), position(end)
    if not 0 < stop - first <= MAX_WAL:
        return False
    previous = None
    for line in lines:
        match = _RECORD.match(line)
        if not match or not line.endswith(b'\n'):
            return False
        manager, lsn, prev, action = match.groups()
        current = position(lsn.decode())
        if not first <= current < stop:
            return False
        if previous is None:
            # A page header may precede the first record.
            if current != first and not (first % 8192 == 0 and current - first in (24, 40)):
                return False
        elif prev != previous or current <= position(previous.decode()):
            return False
        previous = lsn
        if action in _PASSIVE.get(manager, ()):
            continue
        if manager not in (b'Heap', b'Heap2', b'Btree'):
            return False
        refs = _REL.findall(line)
        if not refs or len(refs) != line.count(b'blkref #') or any(
                ref.decode() not in allowed for ref in refs):
            return False
    return previous is not None


def verify(start, end, timeline, allowed, *, command=None):
    if (not 0 < position(end) - position(start) <= MAX_WAL
            or type(timeline) is not int or timeline < 1):
        return False
    if command is None:
        command = ['podman', 'exec', '-e', 'LC_ALL=C', 'raijin-postgres', 'pg_waldump']
    # A private anonymous file drains the child without retaining output in RAM.
    with tempfile.TemporaryFile() as output:
        result = subprocess.run([*command, '-s', start, '-e', end, '-t', str(timeline)],
            stdout=output, stderr=subprocess.DEVNULL, timeout=45, check=False)
        if result.returncode or output.tell() > MAX_OUTPUT:
            return False
        output.seek(0)
        return unchanged(output, start, end, allowed)


def main():
    import json
    import sys
    try:
        start, end = (json.loads(line) for line in sys.stdin)
        if start != dict(end, lsn=start['lsn']):
            return 1
        if not verify(start['lsn'], end['lsn'], end['timeline'], end['allowed']):
            return 1
        print(start['execution'])
        return 0
    except Exception:
        return 1


if __name__ == '__main__':
    raise SystemExit(main())
