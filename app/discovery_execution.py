"""Role-specific orchestration for the Raikou::Kō discovery worker."""

from __future__ import annotations

from app import maintenance
from app.real_worker import (
    DiscoveryMaintenancePause,
    DiscoveryJobCancelled,
    DiscoveryJob, MigrationProject, SessionLocal, Source, TaskState,
    actionable_aws_error_summary, claim_discovery_job, cloud_backend, discover,
    enrich_intelligent_tiering_archive_status, event,
    import_s3_inventory_manifest, or_, runtime_context, runtime_settings,
    safe_worker_error_summary, select, utcnow,
)


ROLE = "raikou-ko"
# Controlled Phase 2 rollout probe. This inert marker is intentionally kept
# with the isolated entrypoint so the deployment can prove that only the
# discovery worker image is replaced.
ROLLOUT_PROBE = "phase2-discovery-1"


@maintenance.guarded_worker
def run_once(role: str = ROLE) -> None:
    """Recover, claim and execute one durable discovery job."""
    if role != ROLE:
        raise RuntimeError(f"Discovery execution does not support role {role!r}")
    with SessionLocal() as session:
        # The deployed Kō uses this isolated entrypoint, not real_worker's
        # legacy role dispatcher. Consume at most one durable probe per turn.
        from app import aws_permission_worker
        if aws_permission_worker.run_one(session):
            return
        settings = runtime_settings(session)
        scope = Source.archived_at.is_(None), or_(MigrationProject.id.is_(None), MigrationProject.status != "PAUSED")
        interrupted = list(session.scalars(select(Source).outerjoin(MigrationProject, Source.migration_project_id == MigrationProject.id).where(Source.status == "DISCOVERING", *scope)))
        for pending_source in interrupted:
            pending_source.status, pending_source.discovery_started_at = "DISCOVERY_QUEUED", None
            pending_job = session.scalar(select(DiscoveryJob).where(DiscoveryJob.source_id == pending_source.id, DiscoveryJob.state == TaskState.RUNNING).order_by(DiscoveryJob.id.desc()).limit(1))
            if pending_job:
                pending_job.state, pending_job.worker_id, pending_job.lease_expires_at = TaskState.READY, None, None
                pending_job.available_at = utcnow()
            else:
                session.add(DiscoveryJob(source_id=pending_source.id))
            event(session, "DISCOVERY_RECOVERED", "Discovery worker interruption recovered from durable page checkpoint", source_id=pending_source.id)
        if interrupted:
            session.commit()
        legacy_queued = list(session.scalars(select(Source).outerjoin(MigrationProject, Source.migration_project_id == MigrationProject.id).where(Source.status == "DISCOVERY_QUEUED", *scope)))
        for queued_source in legacy_queued:
            exists = session.scalar(select(DiscoveryJob.id).where(DiscoveryJob.source_id == queued_source.id, DiscoveryJob.state.in_([TaskState.READY, TaskState.RUNNING])).limit(1))
            if not exists:
                session.add(DiscoveryJob(source_id=queued_source.id))
        if legacy_queued:
            session.commit()
        discovery_job = claim_discovery_job(session, settings.task_lease_seconds)
        if not discovery_job:
            return
        source = session.get(Source, discovery_job.source_id)
        if discovery_job.mode == 'INCREMENTAL_PREFIX':
            from app import incremental_pipeline
            incremental_pipeline.run(session, source, settings, discovery_job)
            return
        if discovery_job.mode == 'IMPORT_MISSING_KEYS':
            from app.import_discovery import run
            run(session,source,settings,discovery_job)
            return
        is_tiering_enrichment = discovery_job.mode == "INTELLIGENT_TIERING_ARCHIVE_PROBE"
        if (not source or source.archived_at is not None or
                (not is_tiering_enrichment and source.status != "DISCOVERY_QUEUED")):
            discovery_job.state, discovery_job.error, discovery_job.lease_expires_at, discovery_job.completed_at = TaskState.FAILED, "Source is no longer eligible for remote discovery", None, utcnow()
            session.commit()
            return
        try:
            if discovery_job.mode == "REMOTE_LIST":
                discover(session, source, settings, discovery_job)
            elif discovery_job.mode == "S3_INVENTORY_MANIFEST":
                import_s3_inventory_manifest(session, source, settings, discovery_job)
            elif is_tiering_enrichment:
                enrich_intelligent_tiering_archive_status(session, source, settings, discovery_job)
            else:
                raise RuntimeError(f"Unsupported discovery job mode {discovery_job.mode}")
        except (DiscoveryMaintenancePause, DiscoveryJobCancelled):
            session.rollback()
            return
        except Exception as error:
            if is_tiering_enrichment:
                discovery_job.state, discovery_job.error = TaskState.FAILED, actionable_aws_error_summary(error)
                discovery_job.lease_expires_at, discovery_job.completed_at = None, utcnow()
                event(session, "INTELLIGENT_TIERING_ARCHIVE_PROBE_FAILED", discovery_job.error, source_id=source.id)
                session.commit()
                return
            finished_at = utcnow()
            if source.discovery_started_at:
                source.discovery_elapsed_seconds = float(source.discovery_elapsed_seconds or 0) + max(0, (finished_at - source.discovery_started_at).total_seconds())
            source.discovery_started_at = None
            source.status, source.discovery_error = "DISCOVERY_FAILED", safe_worker_error_summary(error)
            discovery_job.state, discovery_job.error, discovery_job.lease_expires_at, discovery_job.completed_at = TaskState.FAILED, source.discovery_error, None, finished_at
            event(session, "DISCOVERY_FAILED", source.discovery_error, source_id=source.id)
            session.commit()
