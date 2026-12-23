"""Legacy monitor aggregates correlated to at most five exact waves.

No cache, schema change or approximate total. PostgreSQL executes one correlated
aggregate per selected wave in one round trip, instead of an IN/GROUP BY plan
that may scan the entire inventory. SQLite retains the existing query shape.
"""
from sqlalchemy import BigInteger, case, column, func, select, true, values


def statement(objects, wave_ids, dialect):
    if (not 1 <= len(wave_ids) <= 5
            or any(type(identity) is not int or not 0 < identity < 2**63
                   for identity in wave_ids)
            or len(set(wave_ids)) != len(wave_ids)):
        raise ValueError("Expected one to five distinct wave identities")
    fields = [func.count(objects.c.id).label("total_files"),
              func.coalesce(func.sum(objects.c.size_bytes), 0).label("total_bytes")]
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


def combine(rows):
    """Fold the per-class groups from one query, including unclassified files in totals."""
    result = {}
    for row in rows:
        total = result.setdefault(row['wave_id'], {})
        for key, value in row.items():
            if key not in ('wave_id', 'storage_class'):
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
