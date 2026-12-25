"""Bounded, worker-produced S3 observations separate from Batch receipts."""
from sqlalchemy import BigInteger, Column, DateTime, Integer, MetaData, String, Table

metadata = MetaData()
observations = Table(
    'restore_object_observations', metadata,
    Column('wave_id', BigInteger, primary_key=True),
    Column('attempt_id', BigInteger, primary_key=True),
    Column('object_id', BigInteger, primary_key=True),
    Column('state', String(32), nullable=False),
    Column('observed_at', DateTime(timezone=True), nullable=False),
    Column('http_status', Integer),
    Column('archive_status', String(32)),
    Column('request_id', String(128)),
)

LIMIT = 20
rechecks = Table(
    'restore_batch_recheck_points', metadata,
    Column('attempt_id', BigInteger, primary_key=True),
    Column('checked_at', DateTime(timezone=True), nullable=False),
)
recovery = Table(
    'restore_object_recovery_requests', metadata,
    Column('wave_id', BigInteger, primary_key=True),
    Column('attempt_id', BigInteger, primary_key=True),
    Column('object_id', BigInteger, primary_key=True),
    Column('approved_at', DateTime(timezone=True), nullable=False),
    Column('state', String(32), nullable=False),
    Column('version_id', String(1024)),
    Column('object_key', String(2048), nullable=False),
)


def classify(response, available):
    restore = str(response.get('Restore') or '').lower()
    archive = str(response.get('ArchiveStatus') or '').strip().upper()
    if 'ongoing-request="true"' in restore:
        state = 'IN_PROGRESS'
    elif available:
        state = 'AVAILABLE'
    elif archive in {'ARCHIVE_ACCESS', 'DEEP_ARCHIVE_ACCESS'}:
        state = 'ARCHIVED'
    else:
        state = 'UNVERIFIED'
    return state, archive if archive in {'ARCHIVE_ACCESS', 'DEEP_ARCHIVE_ACCESS'} else None
