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


def inspect(obj, response, now):
    """Never infer a new paid request from ambiguous or stale evidence."""
    from app.real_worker import restore_expiry_from_head_response

    unknown = Evidence('UNVERIFIED')
    if not isinstance(response, dict):
        return unknown
    tag = source_etag(obj.etag)
    storage = response.get('StorageClass', 'STANDARD')
    if (response.get('DeleteMarker') or not tag or source_etag(response.get('ETag')) != tag
            or type(response.get('ContentLength')) is not int or response['ContentLength'] != obj.size_bytes
            or (obj.version_id and response.get('VersionId') != obj.version_id)
            or storage != obj.storage_class):
        return unknown
    if storage == 'INTELLIGENT_TIERING':
        state = tiering_state(response)
        return Evidence(state, response.get('ArchiveStatus') or ('DIRECT_ACCESS' if state == 'AVAILABLE' else None))
    if response.get('ArchiveStatus'):
        return unknown
    if storage in ('GLACIER', 'DEEP_ARCHIVE'):
        if 'Restore' not in response:
            return Evidence('ARCHIVED')
        if re.fullmatch(r'ongoing-request\s*=\s*"true"', str(response['Restore']).strip(), re.I):
            return Evidence('IN_PROGRESS')
        expiry = restore_expiry_from_head_response(response)
        if expiry and expiry > now:
            return Evidence('AVAILABLE', expires_at=expiry)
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
    approved = session.scalar(select(p.approvals.c.run_id)
        .join(p.active, p.active.c.run_id == p.approvals.c.run_id)
        .join(m.Wave, m.Wave.id == p.active.c.wave_id)
        .join(m.WaveCreationConfiguration, m.WaveCreationConfiguration.id == p.approvals.c.configuration_id)
        .where(p.active.c.slot == 1, p.active.c.wave_id == wave_id,
               m.Wave.pipeline_run_id == p.approvals.c.run_id,
               m.Wave.source_id == p.approvals.c.source_id,
               m.Wave.creation_configuration_id == p.approvals.c.configuration_id,
               m.WaveCreationConfiguration.revision == p.approvals.c.revision,
               p.approvals.c.revoked_at.is_(None)))
    if not approved:
        raise ExpressScopeHeld('P0_IMPORT_HELD')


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
        if evidence.state in ('UNVERIFIED', 'IN_PROGRESS'):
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
