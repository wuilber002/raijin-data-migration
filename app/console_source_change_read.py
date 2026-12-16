"""Bounded, conservative validation evidence for managed source reads."""
from sqlalchemy import select

MAX_RECENT_CHANGES = 256


def current_validation(session, source_id, validation_at):
    """Return True/False only when the sampled prefix proves the answer.

    None means insufficient coverage or a missing access path, never false.
    It does not schedule work, build an index or authorize a transfer.
    """
    from app import main, console_batch_indexes
    from app.console_project_summary_pages import _bounded_planner
    if type(source_id) is not int or not 0 < source_id < 2**63:
        raise ValueError('Invalid source identity')
    if validation_at is None:
        return False
    if not console_batch_indexes.matching(session.connection(), 'discovery_changes', ('source_id','detected_at')):
        return None
    table=main.DiscoveryChange
    with _bounded_planner(session):
        rows=list(session.execute(select(table.change_type,table.reprocessed_object_id,table.detected_at).where(
            table.source_id>=source_id,table.source_id<=source_id)
            .order_by(table.source_id.desc(),table.detected_at.desc()).limit(MAX_RECENT_CHANGES+1)))
    for row in rows[:MAX_RECENT_CHANGES]:
        if row.change_type=='MODIFIED' and row.reprocessed_object_id is None:
            if row.detected_at is None:
                return None
            return main.utc_timestamp(validation_at) >= main.utc_timestamp(row.detected_at)
    return None if len(rows)>MAX_RECENT_CHANGES else False
