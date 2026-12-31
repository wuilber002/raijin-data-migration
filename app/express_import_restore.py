"""S3 HEAD evidence for the exact versions reserved by continuous P0."""
from dataclasses import dataclass
from datetime import datetime
import re

from app.express_preparation import source_etag
from app.restore_object_observation import tiering_state


@dataclass(frozen=True)
class Evidence:
    state: str
    archive_status: str | None = None
    expires_at: datetime | None = None
    reason: str | None = None


def inspect(obj, response, now):
    """Never infer a new paid request from ambiguous or stale evidence."""
    from app.real_worker import restore_expiry_from_head_response

    unknown = Evidence('UNVERIFIED', reason='RESTORE_HEADER')
    if not isinstance(response, dict):
        return Evidence('UNVERIFIED', reason='RESPONSE')
    tag = source_etag(obj.etag)
    storage = response.get('StorageClass', 'STANDARD')
    if response.get('DeleteMarker'):
        return Evidence('UNVERIFIED', reason='DELETE_MARKER')
    if not tag or source_etag(response.get('ETag')) != tag:
        return Evidence('UNVERIFIED', reason='ETAG')
    if type(response.get('ContentLength')) is not int or response['ContentLength'] != obj.size_bytes:
        return Evidence('UNVERIFIED', reason='SIZE')
    if obj.version_id and response.get('VersionId') != obj.version_id:
        return Evidence('UNVERIFIED', reason='VERSION')
    if storage != obj.storage_class:
        return Evidence('UNVERIFIED', reason='STORAGE_CLASS')
    if storage == 'INTELLIGENT_TIERING':
        state = tiering_state(response)
        return Evidence(state, response.get('ArchiveStatus') or ('DIRECT_ACCESS' if state == 'AVAILABLE' else None))
    if response.get('ArchiveStatus'):
        return Evidence('UNVERIFIED', reason='ARCHIVE_STATUS')
    if storage in ('GLACIER', 'DEEP_ARCHIVE'):
        if 'Restore' not in response:
            return Evidence('ARCHIVED')
        if re.fullmatch(r'ongoing-request\s*=\s*"true"', str(response['Restore']).strip(), re.I):
            return Evidence('IN_PROGRESS')
        expiry = restore_expiry_from_head_response(response)
        if expiry and re.fullmatch(r'ongoing-request\s*=\s*"false"\s*,\s*expiry-date\s*=\s*"[^"]+"',
                                   str(response['Restore']).strip(), re.I):
            return Evidence('AVAILABLE' if expiry > now else 'EXPIRED', expires_at=expiry)
        return unknown
    if 'Restore' not in response and storage in (
            'STANDARD', 'STANDARD_IA', 'ONEZONE_IA', 'GLACIER_IR', 'REDUCED_REDUNDANCY',
            'EXPRESS_ONEZONE', 'OUTPOSTS', 'SNOW', 'FSX_OPENZFS'):
        return Evidence('AVAILABLE')
    return unknown


def observe(client, source, obj, now):
    request = dict(Bucket=source.s3_bucket, Key=obj.object_key)
    if obj.version_id:
        request['VersionId'] = obj.version_id
    return inspect(obj, client.head_object(**request), now)


def guard(session, wave_id):
    """An exact import is not covered by a legacy single-file pilot grant."""
    from sqlalchemy import select
    from app import main as m, express_import as p
    from app.restore_submission import ExpressScopeHeld
    from app.express_preparation import destination_route_conflict
    approved = session.scalar(select(p.approvals.c.run_id)
        .join(p.active, p.active.c.run_id == p.approvals.c.run_id)
        .join(m.Wave, m.Wave.id == p.active.c.wave_id)
        .join(m.Source, m.Source.id == m.Wave.source_id)
        .join(m.MigrationProject, m.MigrationProject.id == m.Source.migration_project_id)
        .join(m.DynamicPipelineRun, m.DynamicPipelineRun.id == p.active.c.run_id)
        .join(m.WaveCreationConfiguration, m.WaveCreationConfiguration.id == p.approvals.c.configuration_id)
        .where(p.active.c.slot == 1, p.active.c.wave_id == wave_id,
               m.express_priority.active_owner(m.Source, m.MigrationProject),
               m.Source.continuous_transfer_drain_requested.is_(False),
               m.MigrationProject.continuous_transfer_drain_requested.is_(False),
               select(m.RuntimeSettings.id).where(m.RuntimeSettings.id == 1,
                   m.RuntimeSettings.continuous_transfer_drain_requested.is_(False)).exists(),
               m.Wave.restore_reapproval_required.is_(False),
               m.Wave.status.not_in(('PAUSED', 'SUPERSEDED', 'RESTORE_REAPPROVAL_REQUIRED')),
               m.Wave.pipeline_run_id == p.approvals.c.run_id,
               m.Wave.planner_mode == 'P0_IMPORT',
               m.DynamicPipelineRun.planner_version == p.PLANNER,
               m.DynamicPipelineRun.source_id == m.Wave.source_id,
               m.DynamicPipelineRun.scheduled_restores.is_(True),
               m.express_priority.active_run(m.DynamicPipelineRun),
               m.DynamicPipelineRun.restore_days == m.Wave.restore_days,
               m.DynamicPipelineRun.restore_tier == m.Wave.restore_tier,
               m.WaveCreationConfiguration.pipeline_run_id == p.active.c.run_id,
               m.Wave.source_id == p.approvals.c.source_id,
               m.Wave.creation_configuration_id == p.approvals.c.configuration_id,
               m.WaveCreationConfiguration.revision == p.approvals.c.revision,
               p.approvals.c.revoked_at.is_(None)))
    if not approved or destination_route_conflict(session, session.get(m.Wave, wave_id).source):
        raise ExpressScopeHeld('P0_IMPORT_HELD')


def verify_attempt(session, wave, source, item, *, client=None, now=None, after_page=None):
    """Recheck the finite manifest after restart, before a new paid request."""
    from sqlalchemy import select
    from app import main as m, express_import as p
    from app.express_import_plan import S3_PAGE
    from app.restore_submission import ExpressScopeHeld, ImportEvidenceHeld
    witness, entry, obj = m.RestoreObjectResult, m.ImportPipelineItem, m.ObjectRecord
    query = (select(obj, p.members.c.identity).select_from(witness)
        .join(obj, obj.id == witness.object_id)
        .join(entry, entry.object_id == obj.id)
        .join(p.members, p.members.c.object_id == obj.id)
        .where(witness.attempt_id == item['attempt_id'], entry.pipeline_run_id == wave.pipeline_run_id,
               entry.wave_id == wave.id, obj.wave_id == wave.id, obj.source_id == source.id,
               obj.state == 'WAVE_ASSIGNED', obj.is_current_revision.is_(True),
               p.members.c.run_id == wave.pipeline_run_id)
        .order_by(obj.id).limit(S3_PAGE).execution_options(populate_existing=True))
    if not 0 < item['objects'] <= p.MAX_FILES:
        raise ExpressScopeHeld('P0_SELECTION_CHANGED')
    cursor = count = volume = 0
    while True:
        rows = session.execute(query.where(obj.id > cursor)).all()
        if not rows:
            break
        for record, expected in rows:
            if record.id <= cursor or p.identity(source, record) != expected or count >= item['objects']:
                raise ExpressScopeHeld('P0_SELECTION_CHANGED')
            cursor = record.id
            count += 1
            volume += record.size_bytes
            if client is not None:
                guard(session, wave.id)
                evidence = observe(client, source, record, now())
                if evidence.state != 'ARCHIVED':
                    raise ImportEvidenceHeld('P0_' + evidence.state)
        if after_page and count < item['objects']:
            after_page()
    if count != item['objects'] or volume != item.get('size_bytes'):
        raise ExpressScopeHeld('P0_SELECTION_CHANGED')


def classify_page(session, wave, source, objects, client, worker, checkpoint):
    """Keep the frozen identity intact; reuse available copies, never reissue pending work."""
    from sqlalchemy import select
    from app import main as m, express_import as p
    from app.restore_submission import ExpressScopeHeld, ImportEvidenceHeld
    identities = dict(session.execute(select(p.members.c.object_id, p.members.c.identity)
        .join(m.ImportPipelineItem, m.ImportPipelineItem.object_id == p.members.c.object_id)
        .where(p.members.c.run_id == wave.pipeline_run_id,
               m.ImportPipelineItem.pipeline_run_id == wave.pipeline_run_id,
               m.ImportPipelineItem.wave_id == wave.id,
               p.members.c.object_id.in_([o.id for o in objects]))).all())
    ready = set()
    for obj in objects:
        if identities.get(obj.id) != p.identity(source, obj) or not obj.is_current_revision:
            raise ExpressScopeHeld('P0_SELECTION_CHANGED')
        checkpoint()
        evidence = observe(client(), source, obj, worker.utcnow())
        # Only selective recovery reconciles an expired copy against prior consent.
        if evidence.state not in ('ARCHIVED', 'AVAILABLE'):
            raise ImportEvidenceHeld('P0_' + evidence.state)
        if evidence.archive_status:
            obj.archive_status = evidence.archive_status
        if evidence.state == 'AVAILABLE':
            ready.add(obj.id)
            if evidence.expires_at is not None:
                obj.restore_expires_at = evidence.expires_at
                obj.state = m.ObjectState.RESTORED
                obj.restored_at = worker.utcnow()
    checkpoint()
    return ready
