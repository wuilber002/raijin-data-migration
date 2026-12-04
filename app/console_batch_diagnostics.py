"""Durable historical attempt diagnoses, produced only by admitted Root work.

Only derived attempt revisions and applied report metadata enqueue identities.
No original result/objects trigger, GET backfill, independent scheduler or cloud
call is introduced. A read can retain a known old document, explicitly stale.
"""

from datetime import timedelta
import hashlib
import json
import time
import uuid

from sqlalchemy import (BigInteger, Boolean, Column, DateTime, Index, Integer,
    MetaData, String, Table, Text, delete, func, select, text, update)

from app import console_report_page_tokens as tokens, console_report_records as records
from app import restore_diagnostics as kernel

VERSION = 1
REASON_PAGE = 10
MAX_BODY = 1_000_000  # Includes ten reasons with worst-case escaped astral samples.
metadata = MetaData()
entries = Table('console_batch_diagnostic_entries', metadata,
    Column('tenant_id', String(64), primary_key=True),
    Column('attempt_id', BigInteger, primary_key=True),
    Column('wave_id', BigInteger, nullable=False),
    Column('generation', String(32), nullable=False),
    Column('source_version', BigInteger, nullable=False),
    Column('computed_at', DateTime(timezone=True), nullable=False),
    Column('policy_version', Integer, nullable=False),
    Column('record_digest', String(64), nullable=False),
    Column('stamp_json', Text, nullable=False),
    Column('body_digest', String(64), nullable=False),
    Column('body_json', Text, nullable=False))
bootstrap = Table('console_batch_diagnostic_bootstrap', metadata,
    Column('tenant_id', String(64), primary_key=True),
    Column('protocol', Integer, nullable=False),
    Column('policy_version', Integer, nullable=False),
    Column('revision', String(32), nullable=False),
    Column('tracking', String(32), nullable=False),
    Column('cursor_id', BigInteger, nullable=False),
    Column('done', Boolean, nullable=False))
jobs = Table('console_batch_diagnostic_jobs', metadata,
    Column('tenant_id', String(64), primary_key=True),
    Column('attempt_id', BigInteger, primary_key=True),
    Column('queued_at', DateTime(timezone=True), nullable=False),
    Column('due_at', DateTime(timezone=True), nullable=False),
    Column('last_served_version', BigInteger, nullable=False),
    Column('failures', Integer, nullable=False),
    Column('error_code', String(80)),
    Index('ix_console_batch_diagnostic_ready', 'tenant_id', 'last_served_version', 'queued_at', 'attempt_id',
        postgresql_where=text('failures = 0'), sqlite_where=text('failures = 0')),
    Index('ix_console_batch_diagnostic_turn', 'tenant_id', 'due_at', 'last_served_version', 'queued_at', 'attempt_id',
        postgresql_where=text('failures > 0'), sqlite_where=text('failures > 0')),
    Index('ix_console_batch_diagnostic_catalog', 'tenant_id', 'queued_at', 'attempt_id'))
SOURCES = (('epochs', tokens.epochs, 'attempt_id'), ('records', records.records, 'entity_id'))


def _states(connection):
    values = []
    for family, table, _ in SOURCES:
        name = 'console_batch_diagnostic_' + family
        if connection.dialect.name == 'postgresql':
            value = connection.scalar(text('SELECT tgenabled FROM pg_trigger WHERE tgrelid=to_regclass(:table) '
                'AND tgname=:name AND NOT tgisinternal'), dict(table=table.name, name=name))
            values.append((family, table, name, None, value))
        elif connection.dialect.name == 'sqlite':
            for operation in ('INSERT', 'UPDATE', 'DELETE'):
                found = connection.scalar(text("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='trigger' "
                    'AND tbl_name=:table AND name=:name)'), dict(table=table.name, name=name+'_'+operation.lower()))
                values.append((family, table, name, operation, 'O' if found else None))
        else:
            raise ValueError('Unsupported Batch diagnostic database')
    return values


def tracking_ready(connection):
    return tokens.ready(connection) and all(value == 'O' for *_, value in _states(connection))


def install(connection):
    """Empty derived tables/triggers; known checkpoints reset only on a gap.

    Never scan attempts/results or opt a namespace into Batch. A future seed
    protocol and an operator-disabled PG trigger remain untouched.
    """
    metadata.create_all(connection)
    states = _states(connection)
    if any(value != 'O' for *_, value in states):
        connection.execute(update(bootstrap).where(bootstrap.c.protocol == VERSION,
            bootstrap.c.policy_version >= 1, bootstrap.c.policy_version <= kernel.VERSION).values(
            revision=uuid.uuid4().hex, cursor_id=0, done=False))
    for family, table, name, operation, value in states:
        if value is not None:
            continue
        identity = 'attempt_id' if family == 'epochs' else 'entity_id'
        def notify(alias):
            condition = f"{alias}.entity_type='restore_attempts' AND " if family == 'records' else ''
            return f'''INSERT INTO console_batch_diagnostic_jobs
              (tenant_id,attempt_id,queued_at,due_at,last_served_version,failures,error_code)
              SELECT {alias}.tenant_id,{alias}.{identity},CURRENT_TIMESTAMP,CURRENT_TIMESTAMP,
                COALESCE((SELECT source_version FROM console_batch_diagnostic_entries e
                  WHERE e.tenant_id={alias}.tenant_id AND e.attempt_id={alias}.{identity}),0),0,NULL
              WHERE {condition}EXISTS(SELECT 1 FROM console_batch_owner_bootstrap b
                WHERE b.tenant_id={alias}.tenant_id)
              ON CONFLICT(tenant_id,attempt_id) DO NOTHING;'''
        if connection.dialect.name == 'postgresql':
            connection.execute(text(f'''CREATE OR REPLACE FUNCTION {name}() RETURNS trigger LANGUAGE plpgsql AS $fn$
              BEGIN IF TG_OP='UPDATE' AND OLD IS NOT DISTINCT FROM NEW THEN RETURN NULL; END IF;
              IF TG_OP<>'INSERT' THEN {notify('OLD')} END IF;
              IF TG_OP<>'DELETE' THEN {notify('NEW')} END IF;
              RETURN NULL; END $fn$'''))
            connection.execute(text(f'CREATE TRIGGER {name} AFTER INSERT OR UPDATE OR DELETE ON {table.name} '
                f'FOR EACH ROW EXECUTE FUNCTION {name}()'))
        else:
            changed = (' WHEN NOT ('+' AND '.join(f'OLD.{column.name} IS NEW.{column.name}' for column in table.c)+')'
                if operation == 'UPDATE' else '')
            notifications = (notify('OLD') if operation != 'INSERT' else '')+(notify('NEW') if operation != 'DELETE' else '')
            connection.execute(text(f'CREATE TRIGGER {name}_{operation.lower()} AFTER {operation} ON {table.name}'
                f'{changed} BEGIN {notifications} END'))
    return tracking_ready(connection)


def request(connection, current, attempt, at):
    """Internal Root owner-EOF hook, including opt-ins with unchanged metadata."""
    from app import console_read_models as rm
    rm.batch_results._identity(attempt)
    if rm.batch_driver.checkpoint(connection, current) is None:
        return
    previous = connection.scalar(select(entries.c.source_version).where(
        entries.c.tenant_id == current['tenant_id'], entries.c.attempt_id == attempt)) or 0
    if connection.dialect.name == 'postgresql':
        from sqlalchemy.dialects.postgresql import insert
    else:
        from sqlalchemy.dialects.sqlite import insert
    statement = insert(jobs).values(tenant_id=current['tenant_id'], attempt_id=attempt,
        queued_at=at, due_at=at, last_served_version=previous, failures=0, error_code=None)
    connection.execute(statement.on_conflict_do_nothing(index_elements=['tenant_id', 'attempt_id']))


def _seed(connection, current):
    return connection.execute(select(bootstrap).where(bootstrap.c.tenant_id == current['tenant_id'])).mappings().first()


def _eligible(connection, current):
    from app import console_read_models as rm
    return (current['state'] == 'SHADOW' and current['baseline_complete'] and current['capture_enabled']
        and rm.facts.ready(connection, current['tenant_id'])
        and rm.batch_driver.checkpoint(connection, current) is not None
        and rm.batch_activation.ready(connection, current)
        and not rm.batch_driver.pending(connection, current)
        and not any(rm.capture_namespace.pending(connection, current['tenant_id'], entity_type=kind)
            for kind in ('restore_attempts', 'waves')) and tracking_ready(connection))


def _tracking(connection):
    return connection.scalar(select(tokens.control.c.generation).where(tokens.control.c.id == 1))


def _compatible(seed):
    return (seed is not None and seed['protocol'] == VERSION and tokens._hex(seed['revision'])
        and tokens._hex(seed['tracking']) and type(seed['cursor_id']) is int and seed['cursor_id'] >= 0
        and type(seed['policy_version']) is int and 1 <= seed['policy_version'] <= kernel.VERSION)


def _reseed(connection, seed):
    return seed['policy_version'] != kernel.VERSION or seed['tracking'] != _tracking(connection)


def _due(current, at, *, retry):
    base = select(jobs).where(jobs.c.tenant_id == current['tenant_id'])
    if retry:
        return base.where(jobs.c.failures > 0, jobs.c.due_at <= at).order_by(
            jobs.c.due_at, jobs.c.last_served_version, jobs.c.queued_at, jobs.c.attempt_id).limit(1)
    # Fresh derived notifications must not wait for database/app clock skew.
    # Only a failed attempt uses an actual retry deadline.
    return base.where(jobs.c.failures == 0).order_by(
        jobs.c.last_served_version, jobs.c.queued_at, jobs.c.attempt_id).limit(1)


def _next_job(connection, current, at):
    # Mix the reserved-turn cycle separately from seed/job parity. Every
    # sixteen Root revisions both fresh and due-retry lanes get preference,
    # including a one-entity budget and a seed catalog under constant traffic.
    first_retry = (int(current['version'])//16) % 2 == 1
    for retry in (first_retry, not first_retry):
        identity = connection.scalar(_due(current, at, retry=retry).with_only_columns(jobs.c.attempt_id))
        if identity is not None:
            return connection.execute(select(jobs).where(jobs.c.tenant_id == current['tenant_id'],
                jobs.c.attempt_id == identity).with_for_update()).mappings().first()
    return None


def work_pending(connection, current, at):
    if not _eligible(connection, current):
        return False
    seed = _seed(connection, current)
    if seed is None:
        return True
    if not _compatible(seed):
        return False  # A future protocol is never downgraded by a tick.
    return (not seed['done'] or _reseed(connection, seed)
        or any(connection.execute(_due(current, at, retry=retry).with_only_columns(jobs.c.attempt_id)).first() is not None
            for retry in (False, True)))


def pending(connection, current):
    """Logical backlog includes backoff/held work, without reserving its turn."""
    from app import console_read_models as rm
    seed = _seed(connection, current)
    if seed is None and rm.batch_driver.checkpoint(connection, current) is None:
        return False
    return (seed is None or not _compatible(seed) or not seed['done'] or _reseed(connection, seed)
        or connection.execute(select(jobs.c.attempt_id).where(jobs.c.tenant_id == current['tenant_id'])
            .limit(1)).first() is not None)


def _metadata(connection, current, attempt):
    """Two exact PK packets, no original metadata/history join or full ORM."""
    from app import console_read_models as rm
    row = connection.execute(select(records.records.c.entity_id, records.records.c.wave_id,
        records.records.c.order_at, func.substr(records.records.c.payload_json, 1, records.MAX_PACKET+1).label('body'))
        .where(records.records.c.tenant_id == current['tenant_id'], records.records.c.entity_type == 'restore_attempts',
            records.records.c.entity_id == attempt)).mappings().first()
    raw = connection.scalar(select(func.substr(rm.ledger.c.payload_json, 1, 16385)).where(
        rm.ledger.c.tenant_id == current['tenant_id'], rm.ledger.c.entity_type == 'restore_attempts', rm.ledger.c.entity_id == attempt))
    if row is None and raw is None:
        return None
    try:
        if row is None or not isinstance(raw, str) or len(raw) > 16384:
            raise ValueError('Missing applied attempt revision')
        packet = json.loads(raw)
        record = records._decode('restore_attempts', row)
        digest = hashlib.sha256(row['body'].encode()).hexdigest()
        if packet.get('w') != row['wave_id'] or packet.get('report_record_digest') != digest:
            raise ValueError('Attempt metadata and ledger disagree')
        return record, digest
    except (ValueError, TypeError, KeyError, RecursionError, AttributeError) as error:
        raise rm.ProjectionUnavailable('Diagnóstico aguardando metadados aplicados compatíveis.') from error


def _stamp(connection, current, attempt, seed):
    return dict(tokens.fingerprint(connection, current, attempt), diagnostic_revision=seed['revision'])


def _produce(connection, current, attempt, at, seed, deadline):
    from app import console_read_models as rm, console_read_panels as panels, console_batch_report as report
    selected = _metadata(connection, current, attempt)
    if time.monotonic() >= deadline:
        raise rm.ProjectionUnavailable('Orçamento da consolidação do diagnóstico esgotado.')
    if selected is None:
        connection.execute(delete(entries).where(entries.c.tenant_id == current['tenant_id'], entries.c.attempt_id == attempt))
        return
    record, digest = selected
    stamp = _stamp(connection, current, attempt, seed)
    with panels.building(connection, current['tenant_id']) as view:
        diagnosis = report.page(view, attempt, limit=REASON_PAGE)['diagnosis'] if record.report_manifest_key else None
    if time.monotonic() >= deadline:
        raise rm.ProjectionUnavailable('Orçamento da consolidação do diagnóstico esgotado.')
    if _metadata(connection, current, attempt)[1] != digest or _stamp(connection, rm.state(connection), attempt, seed) != stamp:
        raise rm.ProjectionUnavailable('Diagnóstico mudou durante a consolidação.')
    body = dict(attempt_id=attempt, wave_id=record.wave_id,
        state='READY' if diagnosis is not None else 'NO_COMPLETION_REPORT', diagnosis=diagnosis)
    raw = rm.dumps(body)
    if len(raw) > MAX_BODY:
        raise ValueError('Oversized bounded Batch diagnosis')
    rm._upsert(connection, entries, dict(tenant_id=current['tenant_id'], attempt_id=attempt, wave_id=record.wave_id,
        generation=current['generation'], source_version=int(current['version'])+1, computed_at=at,
        policy_version=kernel.VERSION, record_digest=digest, stamp_json=rm.dumps(stamp),
        body_digest=hashlib.sha256(raw.encode()).hexdigest(), body_json=raw), ('tenant_id', 'attempt_id'),
        ('wave_id', 'generation', 'source_version', 'computed_at', 'policy_version', 'record_digest', 'stamp_json', 'body_digest', 'body_json'))
    rm.wave_report_frames.diagnosis_changed(connection, current, record.wave_id, at)


def advance(connection, current, at, limit, *, deadline):
    """At most one document or <=50 derived seed IDs; all work is charged.

    Root serializes writers. Queue removal, publication and the Root revision
    commit together; a concurrent producer waiting on the queue re-enqueues
    after that commit. Failed documents retain their previous good publication.
    """
    from app import console_read_models as rm
    if type(limit) is not int or not 0 <= limit <= rm.batch_recovery.MAX_PAGE:
        raise ValueError('Invalid Batch diagnostic budget')
    if not limit or time.monotonic() >= deadline or not _eligible(connection, current):
        return 0
    if time.monotonic() >= deadline:
        return 0
    seed = _seed(connection, current)
    if seed is None or _compatible(seed) and _reseed(connection, seed):
        rm._upsert(connection, bootstrap, dict(tenant_id=current['tenant_id'], protocol=VERSION,
            policy_version=kernel.VERSION, revision=uuid.uuid4().hex, tracking=_tracking(connection), cursor_id=0, done=False),
            ('tenant_id',), ('protocol', 'policy_version', 'revision', 'tracking', 'cursor_id', 'done'))
        return 1
    if not _compatible(seed):
        return 0
    seed_turn = (int(current['version'])+int(current['version'])//8) % 2 == 0
    job = _next_job(connection, current, at)
    if not seed['done'] and (seed_turn or job is None):
        page = list(connection.scalars(select(records.records.c.entity_id).where(
            records.records.c.tenant_id == current['tenant_id'], records.records.c.entity_type == 'restore_attempts',
            records.records.c.entity_id > seed['cursor_id']).order_by(records.records.c.entity_id).limit(min(limit, 50))))
        processed = []
        for identity in page:
            if time.monotonic() >= deadline:
                break
            request(connection, current, identity, at)
            processed.append(identity)
        if page and not processed:
            return 0
        connection.execute(update(bootstrap).where(bootstrap.c.tenant_id == current['tenant_id']).values(
            cursor_id=processed[-1] if processed else seed['cursor_id'],
            done=len(processed) == len(page) and len(page) < min(limit, 50)))
        return max(1, len(processed))
    if job is None or time.monotonic() >= deadline:
        return 0
    key = (jobs.c.tenant_id == current['tenant_id'], jobs.c.attempt_id == job['attempt_id'])
    try:
        with connection.begin_nested():
            _produce(connection, current, job['attempt_id'], at, seed, deadline)
    except Exception as error:
        # No provider strings/tracebacks in durable admin metadata.
        connection.execute(update(jobs).where(*key).values(failures=min(job['failures']+1, 2**31-1),
            error_code=type(error).__name__[:80], due_at=at+timedelta(seconds=5 if isinstance(error, rm.ProjectionUnavailable) else 30),
            last_served_version=int(current['version'])+1))
    else:
        connection.execute(delete(jobs).where(*key))
    return 1


def diagnostics(connection, current):
    """Bounded admin evidence, not a total count or reader readiness promise."""
    seed = _seed(connection, current)
    sample = list(connection.execute(select(jobs).where(jobs.c.tenant_id == current['tenant_id']).order_by(
        jobs.c.queued_at, jobs.c.attempt_id).limit(21)).mappings())
    return dict(bootstrap=dict(seed) if seed else None, tracking_ready=tracking_ready(connection),
        pending=[dict(row) for row in sample[:20]], more=len(sample) > 20, publication_ready=False)


def read(connection, current, wave, attempt, *, require_fresh=False):
    """A persisted PK document only; never enqueue, compose, fold or repair."""
    from app import console_read_models as rm, console_read_panels as panels
    rm.batch_results._identity(wave)
    rm.batch_results._identity(attempt)
    row = connection.execute(select(*(func.substr(column, 1, MAX_BODY+1).label(column.name)
        if column.name == 'body_json' else func.substr(column, 1, 1025).label(column.name)
        if column.name == 'stamp_json' else column for column in entries.c)).where(
            entries.c.tenant_id == current['tenant_id'], entries.c.attempt_id == attempt)).mappings().first()
    try:
        # Only the admitted builder can consume this transaction's next revision.
        view = panels.current_connection(connection)
        private = view is not None and view.connection is connection
        ceiling = int(current['version']) + int(private)
        if (row is None or row['wave_id'] != wave or row['generation'] != current['generation']
                or row['policy_version'] != kernel.VERSION or not 0 < row['source_version'] <= ceiling
                or rm.facts.timestamp(row['computed_at']) is None):
            raise ValueError('Unavailable diagnostic publication')
        raw = row['body_json']
        if not isinstance(raw, str) or len(raw) > MAX_BODY or hashlib.sha256(raw.encode()).hexdigest() != row['body_digest']:
            raise ValueError('Invalid diagnostic document')
        body = json.loads(raw)
        if (not isinstance(body, dict) or set(body) != {'attempt_id', 'wave_id', 'state', 'diagnosis'}
                or type(body['attempt_id']) is not int or body['attempt_id'] != attempt
                or type(body['wave_id']) is not int or body['wave_id'] != wave
                or body['state'] not in {'READY', 'NO_COMPLETION_REPORT'}
                or (body['diagnosis'] is None) != (body['state'] == 'NO_COMPLETION_REPORT')):
            raise ValueError('Invalid diagnostic fields')
        _validate_diagnosis(body['diagnosis'])
        if body['diagnosis'] is not None and body['diagnosis']['reason_pagination']['attempt_id'] != attempt:
            raise ValueError('Diagnostic pagination has a different owner')
    except (ValueError, TypeError, KeyError, RecursionError) as error:
        raise rm.ProjectionUnavailable('Diagnóstico persistido indisponível; nenhum recálculo foi iniciado.') from error
    fresh = False
    try:
        seed = _seed(connection, current)
        selected = _metadata(connection, current, attempt)
        fresh = (_compatible(seed) and not _reseed(connection, seed) and _eligible(connection, current)
            and selected is not None and selected[0].wave_id == wave and selected[1] == row['record_digest']
            and len(row['stamp_json']) <= 1024 and json.loads(row['stamp_json']) == _stamp(connection, current, attempt, seed))
        if fresh:
            final_seed = _seed(connection, current)
            final_record = _metadata(connection, current, attempt)
            fresh = (_compatible(final_seed) and not _reseed(connection, final_seed)
                and final_seed['revision'] == seed['revision']
                and final_record is not None and final_record[0].wave_id == wave
                and final_record[1] == row['record_digest']
                and json.loads(row['stamp_json']) == _stamp(connection, current, attempt, final_seed))
    except (rm.ProjectionUnavailable, ValueError, TypeError, KeyError, RecursionError):
        fresh = False  # Preserve the dated last-good document; no fallback or repair.
    latest = rm.state(connection)
    if latest['tenant_id'] != current['tenant_id'] or latest['generation'] != current['generation']:
        raise rm.ProjectionUnavailable('A geração mudou durante a leitura; reabra o relatório.')
    if require_fresh and not fresh:
        raise rm.ProjectionUnavailable('Diagnóstico persistido aguardando consolidação atualizada.')
    return dict(body, publication=dict(generation=row['generation'], version=row['source_version'],
        computed_at=rm.facts.timestamp(row['computed_at']).isoformat()), freshness=dict(state='READY' if fresh else 'STALE'))


def _validate_diagnosis(value):
    if value is None:
        return
    if not isinstance(value, dict) or set(value) != {*kernel.diagnosis(dict.fromkeys(kernel.COUNTERS, 0), []), 'reason_pagination'}:
        raise ValueError('Invalid diagnosis contract')
    reasons = value['reasons']
    if not isinstance(reasons, list) or len(reasons) > REASON_PAGE:
        raise ValueError('Invalid diagnosis reason page')
    for reason in reasons:
        if (not isinstance(reason, dict) or set(reason) != {'code', 'http_status', 'message', 'count', 'sample_keys'}
                or not isinstance(reason['code'], str) or not 1 <= len(reason['code']) <= 128
                or not isinstance(reason['message'], str) or len(reason['message']) > 500
                or type(reason['count']) is not int or reason['count'] <= 0
                or reason['http_status'] is not None and (type(reason['http_status']) is not int or not -2**31 <= reason['http_status'] < 2**31)
                or not isinstance(reason['sample_keys'], list) or len(reason['sample_keys']) > 3
                or any(not isinstance(key, str) or len(key) > 2048 for key in reason['sample_keys'])):
            raise ValueError('Invalid diagnosis reason')
    expected = kernel.diagnosis({name: value[name] for name in kernel.COUNTERS}, reasons)
    if any(type(value[name]) is not type(item) or value[name] != item for name, item in expected.items()):
        raise ValueError('Invalid diagnosis counters/summary')
    pagination = value['reason_pagination']
    if (not isinstance(pagination, dict) or set(pagination) != {'attempt_id', 'limit', 'next', 'complete'}
            or type(pagination['attempt_id']) is not int or pagination['attempt_id'] < 1
            or pagination['limit'] != REASON_PAGE or type(pagination['complete']) is not bool
            or pagination['complete'] != (pagination['next'] is None)
            or pagination['next'] is not None and (not isinstance(pagination['next'], str) or len(pagination['next']) > tokens.MAX_TOKEN)):
        raise ValueError('Invalid diagnosis pagination')
