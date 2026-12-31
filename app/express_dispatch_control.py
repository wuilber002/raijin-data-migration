"""Historical dispatch schema and settlement evidence; no grant issuance."""
from datetime import datetime, timedelta
from typing import NamedTuple

from sqlalchemy import BigInteger, CheckConstraint, Column, DateTime, Integer, MetaData, String, Table, case, func, select

from app import express_priority as priority

TTL = timedelta(hours=1)
dispatch_control = Table('express_dispatch_control', MetaData(),
    Column('id', Integer, primary_key=True, autoincrement=False),
    Column('revision', BigInteger, nullable=False),
    Column('source_id', BigInteger, nullable=False),
    Column('job_id', BigInteger, nullable=False),
    Column('fingerprint', String(64), nullable=False),
    Column('candidate', String(64), nullable=False),
    Column('build', String(40), nullable=False),
    Column('boot', String(36), nullable=False),
    Column('generation', BigInteger, nullable=False),
    Column('issued_at', DateTime(timezone=True), nullable=False),
    Column('expires_at', DateTime(timezone=True), nullable=False),
    Column('revoked_at', DateTime(timezone=True)),
    CheckConstraint('id = 1 AND revision > 0 AND expires_at > issued_at'))

prepared_file = Table('express_prepared_file', MetaData(),
    Column('id', Integer, primary_key=True, autoincrement=False),
    Column('job_id', BigInteger, nullable=False),
    Column('project_id', BigInteger, nullable=False),
    Column('source_id', BigInteger, nullable=False),
    Column('prefix', String(1024), nullable=False),
    Column('destination', String(255), nullable=False),
    Column('route', String(1024), nullable=False),
    Column('max_bytes', BigInteger, nullable=False),
    Column('expected_fingerprint', String(64), nullable=False),
    Column('expected_candidate', String(64), nullable=False),
    CheckConstraint('id = 1 AND max_bytes > 0'))


class DispatchWindow(NamedTuple):
    revision: int
    expires_at: datetime
    batch: object | None = None


def artifact(session=None, *, lock=False):
    return None


def active_window(session, *, lock=False, bounded=False):
    """A historical approval must never authorize a new part or commit."""
    return None


def active_revision(session, *, lock=False, bounded=False):
    window = active_window(session, lock=lock, bounded=bounded)
    return window.revision if window else None


def _only_object(job_id):
    """Probe at most two links per step, including for the previous grant."""
    from app import incremental_pipeline as inc, main
    member = main.ImportPipelineItem

    def singleton(column, condition):
        ids = select(column.label('id')).where(condition).correlate(dispatch_control).limit(2).subquery()
        return select(case((func.count() == 1, func.min(ids.c.id)))).scalar_subquery()

    run_id = singleton(inc.batch_runs.c.run_id, inc.batch_runs.c.job_id == job_id)
    return singleton(member.object_id, member.pipeline_run_id == run_id)


def _delivered():
    from app.main import MultipartCheckpointPart as part, ObjectRecord as obj, TransferQueueItem as queue
    # Completed copies keep their audit JSON and part width. Do not mistake
    # that history for a damaged checkpoint or infer remote settlement here.
    return (obj.state.in_(('TRANSFERRED', 'VERIFIED')) & obj.transferred_at.is_not(None)
        & (obj.delivery_integrity_algorithm == 'SHA256_MULTIPART')
        & (obj.delivery_integrity_status == 'OCI_ACCEPTED')
        & (obj.delivery_integrity_verified_at <= obj.transferred_at)
        & priority.valid_checksum_sql(obj.delivery_integrity_checksum)
        & obj.multipart_upload_id.is_(None) & obj.multipart_upload_marker.is_(None)
        & ~select(part.object_id).where(part.object_id == obj.id).exists()
        & select(queue.id).where(queue.object_id == obj.id, queue.source_id == obj.source_id,
            queue.wave_id == obj.wave_id, queue.size_bytes == obj.size_bytes,
            queue.state == 'TRANSFERRED', queue.transferred_at.is_not(None)).exists())


def previous_dispatch_held():
    """A revoked grant can still own a lease or an upload without a part reservation."""
    from app.main import ObjectRecord as obj, TransferQueueItem as queue

    d = dispatch_control.c
    leased = select(queue.id).where(queue.object_id == obj.id,
        (queue.state == 'LEASED') | queue.lease_token.is_not(None) | queue.lease_owner.is_not(None)
        | queue.lease_expires_at.is_not(None)).exists()
    clean = (obj.multipart_upload_marker.is_(None) & obj.multipart_upload_id.is_(None)
             & priority.empty_multipart_checkpoint(obj)
             & priority.no_delivery_evidence(obj) & ~obj.state.in_(('TRANSFERRING', 'TRANSFERRED', 'VERIFIED'))
             & ~select(queue.id).where(queue.object_id == obj.id,
                 (queue.state == 'TRANSFERRED') | queue.transferred_at.is_not(None)).exists())
    # No membership, ambiguous membership or a changed owner is not proof
    # of a clean handoff. Never let a new batch overwrite that decision.
    cleared = select(obj.id).where(obj.id == _only_object(d.job_id), obj.source_id == d.source_id,
                                   ~leased, clean | _delivered()).correlate(dispatch_control).exists()
    return select(d.id).where(d.id == 1, d.revoked_at.is_not(None), ~cleared).correlate(None).exists()
