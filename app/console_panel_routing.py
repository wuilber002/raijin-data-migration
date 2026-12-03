"""Classify only proven progress changes; unknown mutations stay conservative.

Metadata DTOs can depend on fields outside their compact numeric ledger. Never
deduce that a metadata update is irrelevant from an unchanged encoded payload.
"""

from app.console_auth_statistics import KINDS as AUTH_KINDS
from app.console_cost_inputs import KINDS as COST_KINDS
from app.console_report_quantities import HINT_FIELDS as REPORT_HINT_FIELDS

TRANSFER_PROGRESS = frozenset({"p", "v", "e", "last_progress_at", "activity_values", "activity_expires_at", "forecast_progress_bytes"})
AUDIT_PROGRESS = frozenset({"audit_started_at", "audit_bytes", "audit_mbps"})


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
    if kind == 'objects' and changed <= REPORT_HINT_FIELDS:
        return 'report'  # Private report-vector upgrade, not an inventory change.
    if kind == 'objects':
        changed -= REPORT_HINT_FIELDS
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
