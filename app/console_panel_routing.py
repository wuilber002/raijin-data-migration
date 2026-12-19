"""Classify only proven progress changes; unknown mutations stay conservative.

Metadata DTOs can depend on fields outside their compact numeric ledger. Never
deduce that a metadata update is irrelevant from an unchanged encoded payload.
"""

from app.console_auth_statistics import KINDS as AUTH_KINDS
from app.console_cost_inputs import KINDS as COST_KINDS
from app.console_report_quantities import HINT_FIELDS as REPORT_HINT_FIELDS

TRANSFER_PROGRESS = frozenset({"p", "v", "e", "last_progress_at", "activity_values", "activity_expires_at", "forecast_progress_bytes"})
AUDIT_PROGRESS = frozenset({"audit_started_at", "audit_bytes", "audit_mbps"})


def copy_checkpoint(before, after):
    """Only Raiju progress; reject incomplete packets and all membership changes."""
    from app import console_completion_inputs as inputs
    from app import console_read_models as rm
    if (not isinstance(before, dict) or not isinstance(after, dict)
            or after.get('t') != 'TRANSFERRING'):
        return False
    if not (type(after.get('p')) is int and type(before.get('p')) is int
            and type(after.get('b')) is int
            and type(before.get('e')) in (int, float)
            and type(after.get('e')) in (int, float)
            and 0 <= before['e'] <= after['e']
            and 0 <= before['p'] < after['p'] <= after['b']):
        return False
    try:
        for value in (before, after):
            packet = inputs.packet('objects', value)
            if (packet['state'] != value['t'] or packet['source_id'] != value['s']
                    or packet['wave_id'] != value['w'] or packet['size_bytes'] != value['b']
                    or packet['transfer_elapsed_seconds'] != value['e']):
                return False
    except (inputs.InputUpgradePending, ValueError, KeyError, TypeError):
        return False

    def stable(value):
        fixed = {k: v for k, v in value.items() if k not in TRANSFER_PROGRESS}
        fixed['completion_input'] = dict(value['completion_input'])
        del fixed['completion_input']['transfer_elapsed_seconds']
        return rm.dumps(fixed)

    return stable(before) == stable(after)


def transfer_heartbeat(before, after):
    """Applied task identity and health are unchanged; only its wakeup moves."""
    from app import console_read_models as rm, console_task_statistics as tasks, console_report_records
    from datetime import datetime, timedelta
    if (not isinstance(before, dict) or not isinstance(after, dict)
            or after.get('task_version') != tasks.VERSION
            or after.get('report_record_version') != console_report_records.VERSION
            or not after.get('report_record_digest')
            or ('report_record' in after and not isinstance(after['report_record'], dict))
            or after.get('kind') != 'TRANSFER_CONTINUOUS' or after.get('t') != 'RUNNING'
            or any(type(after.get(k)) is not int or after[k] <= 0 for k in ('s', 'w'))
            or any(after.get(k) is not False for k in
                   ('expired', 'expiry_accounted', 'stale_lease', 'has_error'))):
        return False
    try:
        old = datetime.fromisoformat(before['fact_expires_at'])
        new = datetime.fromisoformat(after['fact_expires_at'])
        # task_statistics schedules the wakeup one microsecond after expiry.
        return (rm.now() + timedelta(microseconds=1) < old < new
                and rm.dumps({**before, 'fact_expires_at': after['fact_expires_at']})
                    == rm.dumps(console_report_records.ledger_payload(after)))
    except (KeyError, TypeError, ValueError, OverflowError):
        return False


def progress_mode(kind, before, after):
    if kind == 'restore_object_results':
        return 'report'  # Private Batch counters never invalidate inventory/queue/security.
    if kind in AUTH_KINDS:
        return "security"  # Private global signals cannot affect inventory/queue cards.
    if kind in COST_KINDS:
        return 'cost'  # Price changes cannot invalidate inventory, queue or security counters.
    if not before or not after:
        return None
    changed = {name for name in before.keys() | after.keys() if before.get(name) != after.get(name)}
    if not changed:
        return None
    if (kind == 'tasks' and 'fact_expires_at' in changed
            and changed <= {'fact_expires_at', 'report_record'} and transfer_heartbeat(before, after)):
        return 'transfer_heartbeat'
    if kind == 'objects' and changed <= REPORT_HINT_FIELDS:
        return 'report'  # Private report-vector upgrade, not an inventory change.
    if kind == 'objects':
        changed -= REPORT_HINT_FIELDS
        if ('completion_input' in changed and changed <= TRANSFER_PROGRESS | {'completion_input'}
                and copy_checkpoint(before, after)):
            # Raw, ledger, elapsed-time windows and completion consumers
            # still receive the complete update. Only narrow UI invalidation.
            return 'copy_checkpoint'
    if kind == "transfer_queue_items" and changed <= {"lease_expires_at"}:
        return "transfer"
    if kind != "objects" or not changed <= TRANSFER_PROGRESS | AUDIT_PROGRESS:
        return None
    transfer, audit = bool(changed & TRANSFER_PROGRESS), bool(changed & AUDIT_PROGRESS)
    return "mixed" if transfer and audit else "transfer" if transfer else "audit"


def inventory_signature(payload):
    # Exactly the current-membership/coverage inputs consumed by
    # console_inventory_generations._compact and its revision predicate.
    return tuple(payload.get(name) for name in ("s", "b", "k", "t", "i", "c")) if payload else None
