"""Versioned native provenance; never impersonates a persisted Root point."""
from datetime import datetime
import re

PROTOCOL = 2
PRODUCER = 'postgresql-repeatable-read'
KINDS = frozenset({'source-inventory', 'project-inventory', 'wave-manifest', 'tasks', 'events'})
KEYS = frozenset({'protocol', 'producer', 'tenant_id', 'kind', 'scope_id', 'attempt_id',
    'snapshot_sha256', 'backend_pid', 'backend_started_at', 'sampled_at', 'isolation_level', 'read_only'})


def valid(row, value):
    if (type(value) is not dict or set(value) != KEYS
            or type(value['protocol']) is not int or value['protocol'] != PROTOCOL
            or value['producer'] != PRODUCER or type(value['kind']) is not str or value['kind'] not in KINDS
            or value['tenant_id'] != row['tenant_id'] or value['kind'] != row['kind']
            or type(value['scope_id']) is not int or value['scope_id'] != row['scope_id']
            or type(value['backend_pid']) is not int or not 1 <= value['backend_pid'] < 2**31
            or value['isolation_level'] != 'REPEATABLE READ' or value['read_only'] is not True):
        return False
    for field, length in (('attempt_id', 32), ('snapshot_sha256', 64)):
        if type(value[field]) is not str or re.fullmatch('[0-9a-f]{' + str(length) + '}', value[field]) is None:
            return False
    for field in ('backend_started_at', 'sampled_at'):
        if type(value[field]) is not str or len(value[field]) > 64:
            return False
        try:
            instant = datetime.fromisoformat(value[field])
        except ValueError:
            return False
        if instant.tzinfo is None:
            return False
    return True


def from_snapshot(row, provenance):
    value = provenance.document()
    value.update(protocol=PROTOCOL, tenant_id=row['tenant_id'], kind=row['kind'], scope_id=row['scope_id'])
    return value
