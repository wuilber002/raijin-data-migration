"""Exact-PK operational metadata for the private current report compositor.

No growing Text/relationship is loaded through an ORM Wave/Source. The report
header owns quantitative readiness; this adapter only supplies bounded scalar
metadata in its caller's transaction. A long reapproval reason is an explicit
preview, with current full-text chunks available separately. Never a GET-time
producer, new source of truth or permission to execute a restore.
"""

from types import SimpleNamespace
import time

from sqlalchemy import func, select

TEXT_PREVIEW = 2048
FIELDS = ('id', 'source_id', 'status', 'batch_job_id', 'batch_job_status', 'manifest_key',
    'last_poll_at', 'poll_count', 'availability_head_requests', 'availability_poll_elapsed_seconds',
    'availability_throttle_retries', 'last_availability_poll_objects', 'last_availability_poll_seconds',
    'restore_reapproval_required', 'restore_reapproval_reason', 'restore_reapproval_detected_at', 'created_at')


def wave(view, identity):
    from app import main, console_read_models as rm, console_read_panels as panels
    from fastapi import HTTPException
    if panels.current(view.session) is not view:
        raise RuntimeError('Wave report metadata requires the private builder')
    if type(identity) is not int or not 1 <= identity < 2**63:
        raise ValueError('Invalid wave report metadata identity')
    def check():
        if view.deadline is not None and time.monotonic() >= view.deadline:
            raise rm.ProjectionUnavailable('Orçamento dos metadados da wave encerrado; publicação anterior preservada.')
    check()
    current = rm.state(view.connection)
    if current['tenant_id'] != view.tenant:
        raise rm.ProjectionUnavailable('Metadados da wave fora da cobertura do relatório.')
    table, source = main.Wave.__table__, main.Source.__table__
    limits = {name: TEXT_PREVIEW if name == 'restore_reapproval_reason' else table.c[name].type.length
        for name in FIELDS if name == 'restore_reapproval_reason' or name in
        {'status', 'batch_job_id', 'batch_job_status', 'manifest_key'}}
    columns = [func.substr(table.c[name], 1, limits[name]+1).label(name) if name in limits else table.c[name]
        for name in FIELDS]
    row = view.connection.execute(select(*columns, source.c.id.label('metadata_source'),
        source.c.discovery_completed_at.label('discovery_completed_at'))
        .select_from(table.outerjoin(source, source.c.id == table.c.source_id))
        .where(table.c.id == identity)).mappings().first()
    if row is None:
        raise HTTPException(status_code=404, detail='Wave not found')
    if not rm.scopes.source_allowed(view.connection, row['source_id']):
        raise rm.ProjectionUnavailable('Metadados da wave fora da cobertura do relatório.')
    if row['metadata_source'] != row['source_id'] or any(row[name] is not None and
            (not isinstance(row[name], str) or name != 'restore_reapproval_reason' and len(row[name]) > limit)
            for name, limit in limits.items()):
        raise rm.ProjectionUnavailable('Metadados da wave incompatíveis; nenhum relatório parcial publicado.')
    values = {name: row[name] for name in FIELDS}
    reason, previews = values['restore_reapproval_reason'], {}
    if reason is not None and len(reason) > TEXT_PREVIEW:
        values['restore_reapproval_reason'] = reason[:TEXT_PREVIEW]
        # Lookahead proves truncation, NOT the length of the entire Text.
        previews['restore_reapproval_reason'] = dict(truncated=True, preview_chars=TEXT_PREVIEW)
    check()
    return SimpleNamespace(**values, source=SimpleNamespace(discovery_completed_at=row['discovery_completed_at']),
        report_text_previews=previews)
