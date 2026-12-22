"""Durable replacement-generation preparation under the existing writer lock.

Explicit CLI requests register metadata; the active consumer mirrors committed
input identities before ack. Bounded preparation preserves last-complete
membership independently from the current partial inventory. Validation and
the separately admitted cutover gate publication. No second worker or cloud
operation is introduced; replay uses the existing bounded bootstrap lane.
"""

import json
import uuid
import time
from datetime import timedelta

from sqlalchemy import (BigInteger, Boolean, Column, DateTime, Index, Integer, MetaData,
                        String, Table, Text, and_, exists, func, select, update)

from app import console_generation_context as context

metadata = MetaData()
MIRRORING = ('COHORT', 'PINNING', 'COPYING', 'BUILDING', 'VALIDATING', 'READY')
SEEDING = ('COHORT', 'PINNING')
jobs = Table('console_generation_rebuild', metadata,
    Column('id', Integer, primary_key=True),
    Column('execution_id', String(32), nullable=False),
    Column('active_tenant', String(64), nullable=False),
    Column('candidate_tenant', String(64), nullable=False),
    Column('active_generation', String(32), nullable=False),
    Column('schema_revision', Integer, nullable=False),
    Column('state', String(24), nullable=False),
    Column('cohort_cursor', BigInteger, nullable=False),
    Column('source_cursor', BigInteger, nullable=False),
    Column('copied_members', BigInteger, nullable=False),
    Column('scheduling_turn', BigInteger, nullable=False),
    Column('candidate_failures', Integer, nullable=False),
    Column('candidate_retry_at', DateTime(timezone=True)),
    Column('error_code', String(80)),
    Column('created_at', DateTime(timezone=True), nullable=False),
    Column('updated_at', DateTime(timezone=True), nullable=False))
pins = Table('console_generation_rebuild_pins', metadata,
    Column('execution_id', String(32), primary_key=True),
    Column('source_id', BigInteger, primary_key=True),
    Column('owner_tenant', String(64), nullable=False),
    Column('original_generation', String(32), nullable=False),
    Column('copied_generation', String(32), nullable=False),
    Column('metadata_json', Text, nullable=False),
    Column('cursor_id', BigInteger, nullable=False),
    Column('done', Boolean, nullable=False),
    Index('ix_console_rebuild_retained_generation', 'execution_id', 'owner_tenant', 'original_generation'))


def current(connection):
    return connection.execute(select(jobs).where(jobs.c.id == 1)).mappings().first()


def diagnostics(connection):
    """ADMIN metadata only: bounded samples, never a recount or validation run."""
    job = current(connection)
    if not job:
        return None
    from app import console_generation_validation as validation, console_generation_cleanup as cleanup
    proof = connection.execute(select(validation.control).where(
        validation.control.c.execution_id == job['execution_id'])).mappings().first()
    gc = connection.execute(select(cleanup.checkpoints).where(
        cleanup.checkpoints.c.execution_id == job['execution_id'])).mappings().first()
    work = {}
    for status in ('PENDING', 'ERROR', 'MISMATCH'):
        rows = list(connection.execute(select(validation.checks).where(
            validation.checks.c.execution_id == job['execution_id'], validation.checks.c.status == status)
            .order_by(validation.checks.c.retry_at, validation.checks.c.scope_type,
                validation.checks.c.scope_id).limit(21)).mappings())
        work[status] = dict(count_lower_bound=len(rows), more=len(rows) > 20,
            items=[dict(row) for row in rows[:20]])
    from app import console_cost_parent_validation as financial, console_batch_validation as batch_validation
    return dict(job=dict(job), validation=dict(proof) if proof else None,
        validation_work=work, cleanup=dict(gc) if gc else None,
        batch_comparison=batch_validation.diagnostics(connection, job),
        financial_comparison=financial.diagnostics(connection, job['execution_id']))


def preparing(connection, active):
    row = current(connection)
    return row if row and row['active_tenant'] == active['tenant_id'] and row['state'] in MIRRORING else None


def work(connection, active):
    row = current(connection)
    if not row:
        return None
    if row['state'] == 'COLLECTING':
        owned = row['candidate_tenant'] == active['tenant_id']
    else:
        owned = row['active_tenant'] == active['tenant_id']
    if not owned or row['state'] not in (*MIRRORING, 'CANCELLING', 'COLLECTING'):
        return None
    if row['state'] in ('CANCELLING', 'COLLECTING'):
        from app import console_generation_cleanup as cleanup
        if not cleanup.ready(connection, row['execution_id']):
            return None
    return row


def require_idle(connection):
    from app import console_read_models as rm
    row = current(connection)
    if row and row['state'] in MIRRORING:
        raise rm.ProjectionUnavailable('Reconstrução integral em andamento; aguarde ou cancele antes de alterar seu escopo.')


def request(engine):
    """Request bounded checkpoints, without copying original data in the call."""
    context.require_active()
    from app import console_read_models as rm, console_read_scope as scopes
    from app import console_inventory_generations as inventory, console_read_facts as facts
    from app import console_membership_barrier as membership, console_transfer_evidence as evidence
    from app.console_generation_admin import admitted
    from app.production_migrations import PRODUCTION_SCHEMA_VERSION
    with admitted(engine), rm.projection_transaction(engine) as connection:
        if not rm._lock(connection):
            raise rm.ProjectionUnavailable('Consolidação ocupada; tente novamente.')
        active = rm.state(connection)
        if not active['capture_enabled'] or not active['baseline_complete']:
            raise rm.ProjectionUnavailable('Reconstrução exige captura ativa e baseline concluído.')
        if not evidence.ready(connection, active):
            raise rm.ProjectionUnavailable('Aguarde a preservação do histórico de transferências.')
        from app import console_cost_parent_state as financial
        financial_head = financial.head(connection, active['tenant_id'])
        if financial_head and financial_head['comparison_id']:
            raise rm.ProjectionUnavailable('Validação financeira em andamento; conclua ou cancele antes de reconstruir.')
        old = current(connection)
        from app import console_generation_cleanup as cleanup
        reusable = old and old['state'] in ('CANCELLED', 'SUCCEEDED') and cleanup.finished(connection, old['execution_id'])
        if (old and not reusable) or connection.execute(select(rm.control.c.id).where(rm.control.c.id == 2)).first():
            # A terminal job will also need bounded GC before its slot is reusable.
            raise rm.ProjectionUnavailable('Já existe uma reconstrução ou limpeza pendente.')
        if reusable:
            connection.execute(jobs.delete().where(jobs.c.id == 1))
        tenant = 'generation-'+uuid.uuid4().hex
        candidate = {**active, 'id': 2, 'tenant_id': tenant, 'generation': uuid.uuid4().hex,
            'state': 'BUILDING', 'baseline_complete': False, 'version': 0,
            'last_error_code': None, 'last_error_at': None, 'consecutive_failures': 0}
        connection.execute(rm.control.insert().values(**candidate))
        from app import console_cost_parent_validation as financial_validation
        financial_validation.clone_intent(connection, active, candidate)
        rm.report_vectors.clone_intent(connection, active, candidate)
        rm.wave_report_frames.clone_intent(connection, active, candidate)
        rm.batch_driver.clone_intent(connection, active, candidate)
        cohort = scopes.configuration(connection)
        connection.execute(scopes.activation.insert().values(tenant_id=tenant,
            kind=cohort['kind'], identity=cohort['identity']))
        names = list(connection.scalars(select(rm.bootstrap.c.entity_type).where(
            rm.bootstrap.c.tenant_id == active['tenant_id'])))
        if names:
            connection.execute(rm.bootstrap.insert(), [dict(tenant_id=tenant, entity_type=name,
                cursor_id=0, enumerated=False) for name in names])
        inventory.prepare_initial_capture(connection, tenant)
        facts.prepare(connection, tenant, fresh=True)
        membership.prepare(connection, tenant)
        from app import console_completion_membership
        console_completion_membership.prepare_empty(connection, candidate)
        from app import console_completion_queue_links
        console_completion_queue_links.prepare_empty(connection, candidate)
        rm.completion_events.prepare_empty(connection,candidate)
        rm.flight_capacity_inputs.prepare(connection,candidate,fresh=True)
        rm.flight_live_inputs.prepare(connection,candidate,fresh=True)
        execution = uuid.uuid4().hex
        connection.execute(jobs.insert().values(id=1, execution_id=execution,
            active_tenant=active['tenant_id'], candidate_tenant=tenant,
            active_generation=active['generation'], schema_revision=PRODUCTION_SCHEMA_VERSION, state='COHORT', cohort_cursor=0,
            source_cursor=0, copied_members=0, scheduling_turn=0, candidate_failures=0,
            created_at=rm.now(), updated_at=rm.now()))
        from app import console_generation_validation as validation
        validation.prepare(connection, execution)
        return dict(current(connection))


def mirror(connection, active, selected, consumed):
    """Copy durable wakeups *before* their active ack, in the same transaction."""
    if context.slot() != 1:
        return 0
    from app import console_read_models as rm, console_transfer_evidence as evidence
    row = preparing(connection, active)
    if not row:
        return 0
    applied = set(consumed)
    identities = {}
    for value in selected:
        key = value['entity_type'], value['entity_id']
        if key in applied and key[0] in (*rm.ENTITY_TABLES, *rm.batch_driver.KINDS) and key[0] != evidence.RECEIPTS:
            identities.setdefault(key, dict(tenant_id=row['candidate_tenant'], entity_type=key[0],
                entity_id=key[1], bootstrap=False, queued_at=value['queued_at'], changed_at=value['changed_at'],
                source_id=value['source_id'], previous_source_id=value['previous_source_id']))
    if not identities:
        return 0
    if connection.dialect.name == 'postgresql':
        from sqlalchemy.dialects.postgresql import insert
    else:
        from sqlalchemy.dialects.sqlite import insert
    statement = insert(rm.changes).values(list(identities.values()))
    connection.execute(statement.on_conflict_do_update(index_elements=['tenant_id', 'entity_type', 'entity_id'],
        set_={'changed_at': statement.excluded.changed_at, 'source_id': statement.excluded.source_id,
            'previous_source_id': func.coalesce(rm.changes.c.previous_source_id,
                rm.changes.c.source_id, statement.excluded.previous_source_id)}))
    return len(identities)


def collectible(connection, tenant, generation):
    """Pinning starts before enumeration; GC cannot outrun its source cursor."""
    if context.slot() != 1:
        return True
    row = current(connection)
    if not row or row['active_tenant'] != tenant or row['state'] not in MIRRORING:
        return True
    if row['state'] in SEEDING:
        return False
    return ~exists(select(pins.c.source_id).where(pins.c.execution_id == row['execution_id'],
        pins.c.owner_tenant == tenant, pins.c.original_generation == generation))


def _cohort(connection, row, limit):
    from app import console_read_models as rm, console_read_scope as scopes
    page = list(connection.scalars(select(scopes.members.c.source_id).where(
        scopes.members.c.tenant_id == row['active_tenant'], scopes.members.c.source_id > row['cohort_cursor'])
        .order_by(scopes.members.c.source_id).limit(limit)))
    if page:
        rm._upsert(connection, scopes.members,
            [dict(tenant_id=row['candidate_tenant'], source_id=identity) for identity in page],
            ('tenant_id', 'source_id'), ('source_id',))
    connection.execute(update(jobs).where(jobs.c.id == 1).values(
        cohort_cursor=page[-1] if page else row['cohort_cursor'],
        state='PINNING' if len(page) < limit else 'COHORT', updated_at=rm.now()))
    return max(1, len(page))


def _pin(connection, row, limit):
    from app import console_read_models as rm, console_inventory_generations as inventory
    page = list(connection.execute(select(inventory.heads).where(
        inventory.heads.c.tenant_id == row['active_tenant'], inventory.heads.c.source_id > row['source_cursor'])
        .order_by(inventory.heads.c.source_id).limit(limit)).mappings())
    gen_ids = [head['active_generation'] for head in page if head['active_generation']]
    generations = {gen['generation']: gen for gen in connection.execute(select(inventory.generations).where(
        inventory.generations.c.tenant_id == row['active_tenant'],
        inventory.generations.c.generation.in_(gen_ids))).mappings()} if gen_ids else {}
    records = []
    for head in page:
        if not head['active_generation']:
            continue  # Unknown remains unknown; never promote a partial inventory.
        generation = generations.get(head['active_generation'])
        if not generation or generation['source_id'] != head['source_id'] or generation['state'] != 'ACTIVE':
            raise RuntimeError('Invalid retained inventory generation')
        meta = {key: generation[key] for key in ('token', 'discovery_generation', 'completed_at')}
        meta['head'] = {key: head[key] for key in ('active_token', 'requested_token', 'complete', 'paused', 'rebuild_requested')}
        records.append(dict(execution_id=row['execution_id'], source_id=head['source_id'],
            owner_tenant=row['active_tenant'], original_generation=generation['generation'],
            copied_generation=uuid.uuid4().hex, metadata_json=rm.dumps(meta), cursor_id=0, done=False))
    if records:
        connection.execute(pins.insert(), records)
    connection.execute(update(jobs).where(jobs.c.id == 1).values(
        source_cursor=page[-1]['source_id'] if page else row['source_cursor'],
        state='COPYING' if len(page) < limit else 'PINNING', updated_at=rm.now()))
    return max(1, len(page))


def _copy(connection, row, limit):
    from app import console_read_models as rm, console_inventory_generations as inventory
    pin = connection.execute(select(pins).where(pins.c.execution_id == row['execution_id'],
        pins.c.done.is_(False)).order_by(pins.c.source_id).limit(1)).mappings().first()
    if not pin:
        connection.execute(update(jobs).where(jobs.c.id == 1).values(state='BUILDING', updated_at=rm.now()))
        return 1
    tenant, generation = row['candidate_tenant'], pin['copied_generation']
    meta = json.loads(pin['metadata_json'])
    if pin['cursor_id'] == 0:
        connection.execute(inventory.generations.insert().values(tenant_id=tenant, generation=generation,
            source_id=pin['source_id'], token=meta['token'], discovery_generation=meta['discovery_generation'],
            completed_at=meta['completed_at'], state='ACTIVE', cursor_id=0, summary_json='{}'))
        connection.execute(inventory.heads.insert().values(tenant_id=tenant, source_id=pin['source_id'],
            active_generation=generation, building_generation=None, **meta['head']))
    page = list(connection.execute(select(inventory.members.c.object_id, inventory.members.c.payload_json).where(
        inventory.members.c.tenant_id == pin['owner_tenant'],
        inventory.members.c.generation == pin['original_generation'], inventory.members.c.object_id > pin['cursor_id'])
        .order_by(inventory.members.c.object_id).limit(limit)))
    replacement = {(generation, identity): json.loads(raw) for identity, raw in page}
    # Recompute from retained member evidence, never copy a possibly damaged total.
    gen = dict(connection.execute(select(inventory.generations).where(
        inventory.generations.c.tenant_id == tenant, inventory.generations.c.generation == generation)).mappings().one())
    inventory._replace_members(connection, tenant, {generation: gen}, replacement)
    connection.execute(update(pins).where(pins.c.execution_id == row['execution_id'], pins.c.source_id == pin['source_id'])
        .values(cursor_id=page[-1][0] if page else pin['cursor_id'], done=len(page) < limit))
    connection.execute(update(jobs).where(jobs.c.id == 1).values(
        copied_members=jobs.c.copied_members+len(page), updated_at=rm.now()))
    return max(1, len(page))


def advance_preparation(connection, active, limit):
    """Caller owns the one writer lock and the existing maintenance token."""
    context.require_active()
    if not 1 <= limit <= 1000:
        raise ValueError('Invalid rebuild preparation budget')
    row = preparing(connection, active)
    if not row:
        return 0
    if not _compatible(connection, row, active):
        return 0
    handler = {'COHORT': _cohort, 'PINNING': _pin, 'COPYING': _copy}.get(row['state'])
    if not handler:
        return 0
    from app.console_read_facts import timestamp
    from app import console_read_models as rm
    if row['candidate_retry_at'] and timestamp(row['candidate_retry_at']) > rm.now():
        return 0
    try:
        with connection.begin_nested():
            used = handler(connection, row, limit)
        connection.execute(update(jobs).where(jobs.c.id == 1).values(
            candidate_failures=0, candidate_retry_at=None, error_code=None))
        return used
    except Exception as error:
        _candidate_fault(connection, row, error)
        return limit  # Charge the failed attempt without rolling back active work.


def advance_background(connection, active, limit):
    context.require_active()
    if not 1 <= limit <= 1000:
        raise ValueError('Invalid rebuild background budget')
    row = work(connection, active)
    if not row or row['state'] not in ('CANCELLING', 'COLLECTING'):
        return advance_preparation(connection, active, limit)
    from app import console_read_models as rm, console_generation_cleanup as cleanup
    from app.console_read_facts import timestamp
    if row['candidate_retry_at'] and timestamp(row['candidate_retry_at']) > rm.now():
        return 0
    try:
        with connection.begin_nested():
            used = cleanup.advance(connection, active, row, limit)
        if used:
            connection.execute(update(jobs).where(jobs.c.id == 1).values(
                candidate_failures=0, candidate_retry_at=None, error_code=None))
        return used
    except Exception as error:
        _candidate_fault(connection, row, error)
        return limit


def _candidate_fault(connection, row, error):
    from app import console_read_models as rm
    code = type(error).__name__[:80]
    connection.execute(update(jobs).where(jobs.c.id == 1).values(
        candidate_failures=jobs.c.candidate_failures+1, error_code=code,
        candidate_retry_at=rm.now()+timedelta(seconds=min(60, 5*2**min(4, row['candidate_failures'])))))
    connection.execute(update(rm.control).where(rm.control.c.id == 2,
        rm.control.c.tenant_id == row['candidate_tenant']).values(
        last_error_code=code, last_error_at=rm.now(),
        consecutive_failures=rm.control.c.consecutive_failures+1))


def _compatible(connection, row, active):
    from app.production_migrations import PRODUCTION_SCHEMA_VERSION
    code = ('REBUILD_INPUT_SCHEMA_CHANGED' if row['schema_revision'] != PRODUCTION_SCHEMA_VERSION else
        'REBUILD_ACTIVE_GENERATION_CHANGED' if row['active_generation'] != active['generation'] else None)
    if code:
        # Abandon this incompatible candidate, never the active service. It
        # needs cancellation/cleanup, not implicit replay under a new contract.
        connection.execute(update(jobs).where(jobs.c.id == 1).values(state='FAILED', error_code=code))
    return code is None


def consume_lanes(connection, active, limit, seconds, started, run):
    """One writer/transaction/token and a shared budget, with candidate fairness.

    A candidate fault rolls back its savepoint, not already applied active work.
    Preparation/cutover are separate durable phases; no candidate is published
    to public readers just because its bootstrap has finished.
    """
    from app import console_read_models as rm
    from app.console_read_facts import timestamp
    row = work(connection, active)
    if not row:
        return None
    if row['state'] not in ('CANCELLING', 'COLLECTING') and not _compatible(connection, row, active):
        # Active service remains available; never run an incompatible candidate.
        return None
    if row['candidate_retry_at'] and timestamp(row['candidate_retry_at']) > rm.now():
        return None
    turn = row['scheduling_turn']
    connection.execute(update(jobs).where(jobs.c.id == 1).values(scheduling_turn=turn+1))
    # A one-entity unit otherwise spends every turn applying live traffic and
    # never reaches validation. One bounded comparison turn in eight preserves
    # both producer/candidate progress; a waiting/no-op barrier yields it back.
    if limit == 1 and row['state'] in ('BUILDING', 'VALIDATING', 'READY') and turn % 8 == 7:
        from app import console_generation_validation as validation
        try:
            with connection.begin_nested():
                compared = validation.advance(connection, row, 1)
            if compared:
                return dict(state=active['state'], version=active['version'], processed=0,
                    inventory_processed=compared, rebuild_validation_processed=compared)
        except Exception as error:
            _candidate_fault(connection, row, error)
            return dict(state=active['state'], version=active['version'], processed=0,
                inventory_processed=0, rebuild_failed_attempt_budget=1)
    reserved = max(1, limit//4)
    if row['state'] in ('COHORT', 'PINNING', 'COPYING', 'CANCELLING', 'COLLECTING'):
        if turn % 4 != 3:
            return None  # Ordinary active work also advances prep from its spare budget.
        prepared = advance_background(connection, active, reserved)
        value = (run(limit-prepared) if limit > prepared and time.monotonic()-started < seconds else
            {'state': active['state'], 'processed': 0, 'version': active['version']})
        return {**value, 'inventory_processed': value.get('inventory_processed', 0)+prepared,
            'rebuild_prepared_first': prepared}
    if limit == 1:
        order = [('candidate' if turn % 4 == 3 else 'active', 1)]
    else:
        order = [('active', limit-reserved), ('candidate', reserved)]
        if turn % 4 == 3:
            order.reverse()  # Expensive active publication cannot starve the candidate forever.
    results, used, failed = {}, 0, 0
    for index, (lane, allowance) in enumerate(order):
        if used >= limit or time.monotonic()-started >= seconds:
            break
        allowance = min(allowance if index == 0 else limit-used, limit-used)
        if lane == 'active':
            value = run(allowance)
        else:
            try:
                with connection.begin_nested(), context.candidate():
                    value = run(allowance)
                connection.execute(update(jobs).where(jobs.c.id == 1).values(
                    candidate_failures=0, candidate_retry_at=None, error_code=None))
            except Exception as error:
                # Bound failed attempted work too; its private writes rolled back.
                used += allowance
                failed += allowance
                _candidate_fault(connection, row, error)
                continue
        results[lane] = value
        used += value.get('processed', 0)+value.get('inventory_processed', 0)
    active_result = results.get('active', {'state': active['state'], 'processed': 0,
        'inventory_processed': 0, 'version': active['version']})
    result = {**active_result, 'processed': sum(item.get('processed', 0) for item in results.values()),
        'inventory_processed': sum(item.get('inventory_processed', 0) for item in results.values()),
        'rebuild_failed_attempt_budget': failed, 'rebuild_lanes': results}
    if used < limit and time.monotonic()-started < seconds:
        from app import console_generation_validation as validation
        try:
            with connection.begin_nested():
                compared = validation.advance(connection, current(connection), limit-used)
            result['inventory_processed'] += compared
            result['rebuild_validation_processed'] = compared
        except Exception as error:
            _candidate_fault(connection, row, error)
            result['rebuild_failed_attempt_budget'] += limit-used
    return result
