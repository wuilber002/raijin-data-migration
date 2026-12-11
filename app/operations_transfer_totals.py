"""Exact live-wave totals; persisted-reader coverage gates stay untouched.

PostgreSQL seeks each active wave instead of grouping unrelated inventory.
The global recent-rate sum shares this pass. Scoped rates retain their
independent object ownership query, so foreign projects are not fully scanned.
"""
from sqlalchemy import and_, case, func, select, true


def statement(objects, waves, sources, queue, *, project_id, since, dialect):
    active = select(waves.c.id.label('wave_id'), waves.c.name.label('wave_name'),
                    sources.c.name.label('source_name')).join(
        sources, sources.c.id == waves.c.source_id).where(
        waves.c.id.in_(select(queue.c.wave_id).where(queue.c.state == 'LEASED')),
        sources.c.migration_project_id == project_id if project_id is not None else true(),
    ).subquery('operations_active_waves')
    done = objects.c.state.in_(('TRANSFERRED', 'VERIFIED'))
    flying = objects.c.state == 'TRANSFERRING'
    rate_sources = select(sources.c.id)
    if project_id is not None:
        rate_sources = rate_sources.where(sources.c.migration_project_id == project_id)
    recent = and_(flying, objects.c.transfer_progress_at.is_not(None),
                  objects.c.transfer_progress_at >= since,
                  objects.c.source_id.in_(rate_sources))
    fields = [func.count(objects.c.id).label('total_files'),
              func.coalesce(func.sum(objects.c.size_bytes), 0).label('total_bytes')]
    for name, condition, value in (
            ('transferred_files', done, 1), ('transferred_bytes', done, objects.c.size_bytes),
            ('in_flight_files', flying, 1), ('in_flight_bytes', flying, objects.c.transfer_progress_bytes),
            ('live_mbps', flying, objects.c.transfer_rate_mbps),
            ('recent_live_mbps', recent, objects.c.transfer_rate_mbps)):
        fields.append(func.coalesce(func.sum(case((condition, value), else_=0)), 0).label(name))
    if dialect != 'postgresql':
        return (select(*active.c, *fields).select_from(active.join(objects, objects.c.wave_id == active.c.wave_id))
                .group_by(*active.c).order_by(active.c.wave_id))
    counts = (select(*fields).where(objects.c.wave_id == active.c.wave_id)
              .having(func.count(objects.c.id) > 0).correlate(active).lateral('operations_wave_totals'))
    return select(*active.c, *counts.c).select_from(active.join(counts, true())).order_by(active.c.wave_id)


def read(session, objects, waves, sources, queue, *, project_id, since):
    return list(session.execute(statement(objects, waves, sources, queue, project_id=project_id,
        since=since, dialect=session.get_bind().dialect.name)).mappings())
