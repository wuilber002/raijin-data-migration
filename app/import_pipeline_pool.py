"""Shared admission slots, never shared file membership or wave parameters.

Only scheduled file-import runs on one source participate. Ordinary dynamic
pipelines retain their full-completion FIFO boundary. All writers already
serialize on the source lock; these probes read operational metadata only.
"""
from sqlalchemy import and_,inspect,or_,select
from sqlalchemy.orm import aliased
from app import console_pipeline_order as ordering

TERMINAL_WAVES=('COMPLETED','VERIFIED','TRANSFERRED','SUPERSEDED')
HELD_WAVES=('PAUSED','FAILED','RESTORE_REQUEST_FAILED','RESTORE_REAPPROVAL_REQUIRED',
    'TRANSFERRED_WITH_ERRORS','VERIFICATION_FAILED')
AVAILABLE_WAVES=('RESTORED','TRANSFERRING','TRANSFER_DRAINING','TRANSFERRED','COMPLETED','VERIFIED')


def healthy_seed(model):
    from app import main as m
    return select(m.Wave.id).where(m.Wave.pipeline_run_id==model.id,or_(
        m.Wave.status.in_(AVAILABLE_WAVES),
        and_(m.Wave.batch_job_id.is_not(None),m.Wave.status.in_(
            ('RESTORE_REQUESTED','RESTORE_REQUEST_ACCEPTED','RESTORING','RESTORE_DRAINING'))),
    )).correlate(model).exists()


def held_waves(model):
    from app import main as m
    return select(m.Wave.id).where(m.Wave.pipeline_run_id==model.id,
        m.Wave.status.in_(HELD_WAVES)).correlate(model).exists()


def can_yield(model):
    """A sealed import may yield slots, never an unvalidated/held predecessor."""
    from app import main as m
    return and_(model.planner_version==m.IMPORT_PIPELINE_PLANNER_VERSION,
        model.generation_completed_at.is_not(None),model.status!='NEEDS_ATTENTION',
        model.restore_validation_wave_id.is_(None),~held_waves(model),healthy_seed(model))


def wave_filters(run):
    from app import main as m
    imports=select(m.DynamicPipelineRun.id).where(m.DynamicPipelineRun.source_id==run.source_id,
        m.DynamicPipelineRun.scheduled_restores.is_(True),
        m.DynamicPipelineRun.planner_version.in_((m.IMPORT_PIPELINE_PLANNER_VERSION, m.express_import.PLANNER)),
        m.DynamicPipelineRun.status!='HISTORICAL')
    return (m.Wave.source_id==run.source_id,m.Wave.pipeline_run_id.in_(imports))


def active_waves(session,run):
    from app import main as m
    return list(session.scalars(select(m.Wave).where(*wave_filters(run),
        m.Wave.status.not_in(TERMINAL_WAVES)).order_by(m.Wave.id)))


def first_wave(session,run):
    from app import main as m
    return session.scalar(select(m.Wave).where(*wave_filters(run),m.Wave.status!='SUPERSEDED')
        .order_by(m.Wave.id).limit(1))


def blocker_query(source_id,position,identity):
    from app import main as m
    model=m.DynamicPipelineRun;rank=ordering.rank(model.__table__)
    return select(model.id).where(model.source_id==source_id,
        model.scheduled_restores.is_(True),model.planner_version==m.IMPORT_PIPELINE_PLANNER_VERSION,
        model.status.not_in(('COMPLETED','HISTORICAL')),
        or_(rank<position,and_(rank==position,model.id<=identity)),or_(
            model.status=='NEEDS_ATTENTION',held_waves(model),
            and_(model.id!=identity,model.restore_validation_wave_id.is_not(None)),
        ))


def blocked_submission_runs():
    """Filter before the claim page limit, so held work cannot starve polling."""
    from app import main as m
    owner=aliased(m.DynamicPipelineRun)
    return select(owner.id).where(owner.scheduled_restores.is_(True),
        owner.planner_version==m.IMPORT_PIPELINE_PLANNER_VERSION,
        owner.status.not_in(('COMPLETED','HISTORICAL')),
        blocker_query(owner.source_id,ordering.rank(inspect(owner).selectable),owner.id)
            .correlate(owner).exists())


def blocker(session,run):
    """Do not advance beyond a paused/failed/isolated earlier configuration.

    Later configurations cannot retroactively stop earlier work. An isolated
    validation remains local to its owner, enforced by the existing releaser.
    """
    from app import main as m
    if run.planner_version != m.IMPORT_PIPELINE_PLANNER_VERSION:return None
    model=m.DynamicPipelineRun
    return session.scalar(blocker_query(run.source_id,run.queue_position or run.id,run.id)
        .order_by(ordering.rank(model.__table__),model.id).limit(1))
