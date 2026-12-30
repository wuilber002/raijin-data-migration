"""Durable STS authentication circuit breaker, scoped to an effective profile.

The breaker stores only identifiers. Sanitized evidence is separate. Reads never
probe AWS. Only an explicit, admitted admin validation can clear an incident.
"""
import hashlib
import json
import re
from uuid import uuid4

from botocore.exceptions import ClientError
from sqlalchemy import (BigInteger, Column, DateTime, Index, Integer, MetaData,
    String, Table, select, update)
from sqlalchemy.orm import joinedload

metadata = MetaData()
blocks = Table('aws_auth_blocks', metadata,
    Column('context_key', String(64), primary_key=True),
    Column('connection_id', Integer, nullable=False),
    Column('aws_region', String(64), nullable=False),
    Column('source_id', Integer, nullable=False),
    Column('state', String(16), nullable=False),
    Column('incident_id', String(32), nullable=False),
    Column('first_failure_at', DateTime(timezone=True), nullable=False),
    Column('last_failure_at', DateTime(timezone=True), nullable=False),
    Column('failure_count', BigInteger, nullable=False),
    Column('error_code', String(80), nullable=False),
    Column('operation', String(80), nullable=False),
    Column('request_id', String(256)),
    Column('unblocked_at', DateTime(timezone=True)),
    Column('unblocked_by', String(80)),
    Index('ix_aws_auth_block_connection', 'state', 'connection_id', 'aws_region'))


def register_tables(target):
    for table in metadata.tables.values(): table.to_metadata(target)


class AwsAuthBlocked(RuntimeError):
    pass


def context(source):
    from app import main
    if source is None or source.aws_connection_id is None or source.aws_connection is None:
        return None
    profile = main.source_endpoint_configuration(source)
    value = dict(connection_id=source.aws_connection_id, aws_region=source.aws_region,
        sts_endpoint=profile['sts_endpoint_url'] or None, tls_ca=profile['tls_ca_bundle_path'] or None)
    return dict(context_key=hashlib.sha256(json.dumps(value, sort_keys=True).encode()).hexdigest(),
        connection_id=source.aws_connection_id, aws_region=source.aws_region, source_id=source.id)


def configuration_fingerprint(source):
    from app import main
    connection = source.aws_connection
    value = dict(context=context(source), secret=connection.secret_ocid,
        role=connection.migration_role_arn, account=connection.aws_account_id,
        profile=main.source_endpoint_configuration(source))
    return hashlib.sha256(json.dumps(value, sort_keys=True).encode()).hexdigest()


def fatal_error(error):
    """Structured STS errors only; never search arbitrary text or classify OCI."""
    seen = set()
    for _ in range(8):
        if error is None or id(error) in seen: break
        seen.add(id(error))
        if isinstance(error, ClientError):
            response = error.response or {}
            code = (response.get('Error') or {}).get('Code')
            operation = getattr(error, 'operation_name', None)
            if code == 'InvalidClientTokenId' and operation in {'AssumeRole', 'GetCallerIdentity'}:
                request_id = (response.get('ResponseMetadata') or {}).get('RequestId')
                return dict(error_code=code, operation=operation,
                    request_id=request_id if isinstance(request_id, str) and re.fullmatch(r'[A-Za-z0-9/_.:+-]{1,256}', request_id) else None)
        error = error.__cause__ or error.__context__
    return None


def record_failure(session, source, error):
    """Same worker transaction as failure/release; unique key handles races."""
    from app import main
    evidence = fatal_error(error)
    if not evidence: return False
    scope = context(source)
    if not scope: return False
    from sqlalchemy.dialects.postgresql import insert as pg_insert
    from sqlalchemy.dialects.sqlite import insert as sqlite_insert
    insert = pg_insert if session.bind.dialect.name == 'postgresql' else sqlite_insert
    at = main.utcnow()
    values = dict(**scope, **evidence, state='BLOCKED', incident_id=uuid4().hex,
        first_failure_at=at, last_failure_at=at, failure_count=1)
    created = session.execute(insert(blocks).values(**values).on_conflict_do_nothing(
        index_elements=['context_key']).returning(blocks.c.context_key)).first() is not None
    if not created:
        # Every real failure rotates the CAS token: validation started before
        # this failure must not clear the newer incident.
        reopened = session.execute(update(blocks).where(blocks.c.context_key == scope['context_key'],
            blocks.c.state == 'CLEARED').values(**{key:value for key,value in values.items() if key != 'context_key'},
                unblocked_at=None, unblocked_by=None).returning(blocks.c.context_key)).first() is not None
        if not reopened:
            session.execute(update(blocks).where(blocks.c.context_key == scope['context_key'],
                blocks.c.state == 'BLOCKED').values(incident_id=values['incident_id'], last_failure_at=at,
                    failure_count=blocks.c.failure_count+1, source_id=source.id, **evidence))
        created = reopened
    from app.wave_health import safe_message
    cause = error
    for _ in range(8):
        if isinstance(cause, ClientError) and cause.operation_name == evidence['operation']:
            detail = safe_message((cause.response.get('Error') or {}).get('Message'))
            if detail:
                main.record_event(session, 'AWS_AUTH_EVIDENCE', values['incident_id'] + ' ' + detail,
                                  source_id=source.id)
            break
        cause = cause.__cause__ or cause.__context__
        if cause is None:
            break
    if created:
        main.record_event(session, 'AWS_AUTH_CONTEXT_BLOCKED',
            f"AWS authentication blocked: connection #{scope['connection_id']}, region {scope['aws_region']}; "
            'InvalidClientTokenId. Correct credentials and validate/unlock in AWS connection settings; no new restore.',
            source_id=source.id)
    return True


def is_blocked(session, source):
    scope = context(source)
    return bool(scope and session.scalar(select(blocks.c.context_key).where(
        blocks.c.context_key == scope['context_key'], blocks.c.state == 'BLOCKED')))


def require_available(session, source):
    if is_blocked(session, source):
        raise AwsAuthBlocked('AWS authentication context blocked; operator validation/unlock required')


def affected_sources(session, rows):
    """Only the source metadata catalog of affected connections; no inventory."""
    from app import main
    result = {row['context_key']:[] for row in rows}
    if not rows: return result
    connection_ids = {row['connection_id'] for row in rows}
    sources = session.scalars(select(main.Source).options(joinedload(main.Source.aws_connection),
        joinedload(main.Source.aws_connection_region)).where(main.Source.aws_connection_id.in_(connection_ids),
            main.Source.archived_at.is_(None)).order_by(main.Source.id))
    for source in sources:
        scope = context(source)
        if scope and scope['context_key'] in result:
            result[scope['context_key']].append(source)
    return result


def blocked_source_ids(session):
    rows = list(session.execute(select(blocks.c.context_key, blocks.c.connection_id).where(
        blocks.c.state == 'BLOCKED')).mappings())
    return {source.id for sources in affected_sources(session, rows).values() for source in sources}


def preview(session, connection_id):
    rows = list(session.execute(select(blocks).where(blocks.c.connection_id == connection_id,
        blocks.c.state == 'BLOCKED').order_by(blocks.c.aws_region, blocks.c.context_key).limit(51)).mappings())
    sources = affected_sources(session, rows[:50])
    return dict(items=[dict(row, source_id=sources[row['context_key']][0].id if sources[row['context_key']] else None,
        sources=[dict(id=source.id, name=source.name) for source in sources[row['context_key']][:20]],
        source_count=len(sources[row['context_key']])) for row in rows[:50]], more=len(rows)>50)
