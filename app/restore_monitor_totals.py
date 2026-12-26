"""Legacy monitor aggregates correlated to at most five exact waves.

No cache, schema change or approximate total. PostgreSQL executes one correlated
aggregate per selected wave in one round trip, instead of an IN/GROUP BY plan
that may scan the entire inventory. SQLite retains the existing query shape.
"""
from sqlalchemy import BigInteger, case, column, func, select, true, values

DELIVERED = ("TRANSFERRED", "VERIFIED", "PRESENT_IN_DESTINATION")
UNTIMED = ("INTELLIGENT_TIERING", "INTELLIGENT_TIERING_ARCHIVE_ACCESS",
           "INTELLIGENT_TIERING_DEEP_ARCHIVE_ACCESS")


def add_pending(total, tier, count, size):
    """Fold requested, undelivered files from the existing state/tier groups."""
    total['pending_files'] = total.get('pending_files', 0) + count
    total['pending_bytes'] = total.get('pending_bytes', 0) + size
    if tier in UNTIMED:
        total['untimed_files'] = total.get('untimed_files', 0) + count


def expiry_fields(objects):
    if not {"restore_requested_at", "restore_expires_at"}.issubset(objects.c.keys()):
        return []
    requested = objects.c.restore_requested_at.is_not(None)
    pending = requested & objects.c.state.notin_(DELIVERED)
    return [
        func.max(case((requested, 1), else_=0)).label("has_restore_request"),
        func.count().filter(pending).label("requested_pending_files"),
        func.coalesce(func.sum(objects.c.size_bytes).filter(pending), 0).label("requested_pending_bytes"),
        func.min(objects.c.restore_expires_at).filter(pending).label("pending_restore_expires_at"),
        func.max(objects.c.restore_expires_at).filter(pending).label("last_pending_expiry"),
    ]


def statement(objects, wave_ids, dialect):
    if (not 1 <= len(wave_ids) <= 5
            or any(type(identity) is not int or not 0 < identity < 2**63
                   for identity in wave_ids)
            or len(set(wave_ids)) != len(wave_ids)):
        raise ValueError("Expected one to five distinct wave identities")
    fields = [func.count(objects.c.id).label("total_files"),
              func.coalesce(func.sum(objects.c.size_bytes), 0).label("total_bytes"),
              *expiry_fields(objects)]
    states = (("restored", ("RESTORED", "TRANSFERRING", "TRANSFERRED", "VERIFIED")),
              ("transferred", ("TRANSFERRED", "VERIFIED")), ("failed", ("FAILED",)))
    for prefix, selected in states:
        condition = objects.c.state.in_(selected)
        fields.extend((func.coalesce(func.sum(case((condition, 1), else_=0)), 0)
                       .label(prefix + "_files"),
                       func.coalesce(func.sum(case((condition, objects.c.size_bytes), else_=0)), 0)
                       .label(prefix + "_bytes")))
    group = []
    if 'storage_class' in objects.c:
        group.append(objects.c.storage_class)
        fields.extend(group)
    if dialect != "postgresql":
        return (select(objects.c.wave_id, *fields).where(objects.c.wave_id.in_(wave_ids))
                .group_by(objects.c.wave_id, *group))
    selected = (values(column("wave_id", BigInteger), name="monitor_wave_ids")
                .data([(identity,) for identity in wave_ids]))
    counts = (select(*fields).where(objects.c.wave_id == selected.c.wave_id)
              .group_by(*group).correlate(selected).lateral("monitor_wave_totals"))
    return select(selected.c.wave_id, *counts.c).select_from(selected.join(counts, true()))


def read(session, objects, wave_ids):
    if not wave_ids:
        return {}
    query = statement(objects, wave_ids, session.get_bind().dialect.name)
    return combine(session.execute(query).mappings())


def monitor_fields(total, fields):
    from app.console_restore_monitor import expiry_clock, expiry_window

    return dict(storage_classes=total.get('storage_classes', []),
                tier_totals=total.get('tier_totals', {}),
                expiry_clock=expiry_clock(total.get('has_restore_request'),
                                          total.get('pending_restore_expires_at')),
                expiry_window=expiry_window(total),
                **{name:total.get(name, 0) for name in fields})


def combine(rows):
    """Fold the per-class groups from one query, including unclassified files in totals."""
    result = {}
    for row in rows:
        total = result.setdefault(row['wave_id'], {})
        if 'requested_pending_files' in row:
            add_pending(total, row.get('storage_class'), int(row['requested_pending_files']),
                        int(row['requested_pending_bytes']))
        for key, value in row.items():
            if key == 'pending_restore_expires_at':
                if value is not None and (total.get(key) is None or value < total[key]):
                    total[key] = value
            elif key == 'last_pending_expiry':
                if value is not None and (total.get(key) is None or value > total[key]):
                    total[key] = value
            elif key == 'has_restore_request':
                total[key] = bool(total.get(key) or value)
            elif key not in ('wave_id', 'storage_class', 'requested_pending_files', 'requested_pending_bytes'):
                total[key] = total.get(key, 0) + int(value)
        if 'storage_class' in row:
            tiers = total.setdefault('tier_totals', {})
            name = row['storage_class']
            if name and name != 'UNKNOWN':
                tier = tiers.setdefault(name, dict(objects=0, bytes=0))
                tier['objects'] += int(row['total_files'])
                tier['bytes'] += int(row['total_bytes'])
    for total in result.values():
        if 'tier_totals' in total:
            total['storage_classes'] = sorted(total['tier_totals'])
    return result
