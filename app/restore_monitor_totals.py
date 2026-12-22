"""Legacy monitor aggregates correlated to at most five exact waves.

No cache, schema change or approximate total. PostgreSQL executes one correlated
aggregate per selected wave in one round trip, instead of an IN/GROUP BY plan
that may scan the entire inventory. SQLite retains the existing query shape.
"""
from sqlalchemy import BigInteger, case, column, func, select, true, values


def storage_classes(objects, dialect):
    tier = objects.c.storage_class.distinct()
    aggregate = func.string_agg(tier, ',') if dialect == 'postgresql' else func.group_concat(tier)
    return aggregate.label('storage_classes')


def tier_names(raw):
    return sorted({name for name in (raw or '').split(',') if name and name != 'UNKNOWN'})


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
    if 'storage_class' in objects.c:
        fields.append(storage_classes(objects, dialect))
    if dialect != "postgresql":
        return (select(objects.c.wave_id, *fields).where(objects.c.wave_id.in_(wave_ids))
                .group_by(objects.c.wave_id))
    selected = (values(column("wave_id", BigInteger), name="monitor_wave_ids")
                .data([(identity,) for identity in wave_ids]))
    counts = (select(*fields).where(objects.c.wave_id == selected.c.wave_id)
              .correlate(selected).lateral("monitor_wave_totals"))
    return select(selected.c.wave_id, *counts.c).select_from(selected.join(counts, true()))


def read(session, objects, wave_ids):
    if not wave_ids:
        return {}
    query = statement(objects, wave_ids, session.get_bind().dialect.name)
    return {row["wave_id"]: {key: tier_names(value) if key == 'storage_classes' else int(value)
                             for key, value in row.items() if key != "wave_id"}
            for row in session.execute(query).mappings()}
