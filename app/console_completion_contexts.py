"""Root-owned copy-on-write contexts at the numeric completion frame's point.

Only a private producer writes/advances these frames. All source membership is
frozen with paid stable-ID pages. Additional fixed-PK dependencies may be frozen
until close; a missing key after close never falls back to the live ledger.
The source-owned seal is not a proof of cross-owner membership, a complete DTO,
or permission to promote a reader. There is no request/startup-driven work.
"""

import json

from sqlalchemy import (BigInteger, Boolean, Column, Index, Integer, MetaData,
    String, Table, Text, func, select, update)

from app import console_completion_frames as frames, console_completion_inputs as inputs
from app import console_completion_membership as membership

VERSION = 1
KINDS = membership.KINDS
MAX_LEDGER = inputs.MAX_PACKET+131072
MAX_CONTROL = 4096


def _packet_bound(kind):
    return inputs.MAX_PACKET if kind == 'sources' else 8192


def _ledger_bound(kind):
    return MAX_LEDGER if kind == 'sources' else 65536


metadata = MetaData()
heads = Table('console_completion_context_heads', metadata,
    Column('tenant_id', String(64), primary_key=True), Column('protocol', Integer, nullable=False),
    Column('capturing_generation', String(32)))
jobs = Table('console_completion_context_jobs', metadata,
    Column('tenant_id', String(64), primary_key=True), Column('generation', String(32), primary_key=True),
    Column('protocol', Integer, nullable=False), Column('root_generation', String(32), nullable=False),
    Column('source_id', BigInteger, nullable=False), Column('state', String(16), nullable=False),
    Column('frontiers_json', Text, nullable=False), Column('cursors_json', Text, nullable=False),
    Column('kind_index', Integer, nullable=False), Column('global_coverage', Boolean, nullable=False),
    Column('error_code', String(80)))
copies = Table('console_completion_context_rows', metadata,
    Column('tenant_id', String(64), primary_key=True), Column('generation', String(32), primary_key=True),
    Column('entity_type', String(64), primary_key=True), Column('entity_id', BigInteger, primary_key=True),
    Column('protocol', Integer, nullable=False), Column('present', Boolean, nullable=False),
    Column('valid', Boolean, nullable=False), Column('member', Boolean, nullable=False),
    Column('source_id', BigInteger), Column('wave_id', BigInteger),
    Column('payload_json', Text, nullable=False),
    Index('ix_console_completion_context_owner', 'tenant_id', 'generation', 'entity_type', 'source_id', 'entity_id'),
    Index('ix_console_completion_context_wave', 'tenant_id', 'generation', 'entity_type', 'wave_id', 'entity_id'))
Index('ix_console_completion_context_members', copies.c.tenant_id, copies.c.generation,
    copies.c.entity_type, copies.c.entity_id,
    postgresql_where=copies.c.member.is_(True), sqlite_where=copies.c.member.is_(True))


def _key(table, current, generation):
    return table.c.tenant_id == current['tenant_id'], table.c.generation == generation


def _head(connection, current):
    return connection.execute(select(heads).where(heads.c.tenant_id == current['tenant_id'])).mappings().first()


def _control(raw):
    if not isinstance(raw, str) or len(raw) > MAX_CONTROL:
        raise ValueError('Invalid completion context control size')
    value = json.loads(raw)
    if (not isinstance(value, dict) or set(value) != set(KINDS)
            or any(type(number) is not int or not 0 <= number < 2**63 for number in value.values())):
        raise ValueError('Invalid completion context cursor')
    return value


def _get(connection, current, generation):
    from app import console_read_models as rm
    frame = frames._get(connection, current, generation)
    row = connection.execute(select(*(func.substr(column, 1, MAX_CONTROL+1).label(column.name)
        if column.name in {'frontiers_json', 'cursors_json'} else column for column in jobs.c))
        .where(*_key(jobs, current, generation))).mappings().first()
    try:
        if (row is None or row['protocol'] != VERSION or row['root_generation'] != current['generation']
                or row['source_id'] != frame['source_id'] or row['state'] not in {'CAPTURING', 'SEALED', 'ABORTED'}
                or type(row['kind_index']) is not int or not 0 <= row['kind_index'] <= len(KINDS)
                or type(row['global_coverage']) is not bool):
            raise ValueError('Invalid completion context identity')
        frontiers, cursors = _control(row['frontiers_json']), _control(row['cursors_json'])
        if (any(cursors[kind] > frontiers[kind] for kind in KINDS)
                or row['state'] == 'SEALED' and (row['kind_index'] != len(KINDS) or frame['state'] != 'SEALED')):
            raise ValueError('Invalid completion context progress')
        if row['state'] == 'CAPTURING':
            head = _head(connection, current)
            if not head or head['protocol'] != VERSION or head['capturing_generation'] != generation:
                raise ValueError('Completion context capture head changed')
        return dict(row, frontiers=frontiers, cursors=cursors, frame=frame)
    except (ValueError, TypeError, KeyError, RecursionError) as error:
        raise rm.ProjectionUnavailable('Contexto de conclusão incompatível; dados preservados.') from error


def _rows(connection, current, generation, kind, ids):
    return {row['entity_id']:dict(row) for row in connection.execute(select(*(
        func.substr(column, 1, _packet_bound(kind)+1).label(column.name) if column.name == 'payload_json' else column
        for column in copies.c)).where(*_key(copies, current, generation), copies.c.entity_type == kind,
            copies.c.entity_id.in_(ids))).mappings()} if ids else {}


def _decode(row, kind):
    if row['protocol'] != VERSION or type(row['present']) is not bool or row['valid'] is not True:
        raise ValueError('Invalid frozen completion context')
    if not isinstance(row['payload_json'], str) or len(row['payload_json']) > _packet_bound(kind):
        raise ValueError('Oversized completion context')
    packet = json.loads(row['payload_json'])
    if not row['present']:
        if packet is not None or row['source_id'] is not None or row['wave_id'] is not None:
            raise ValueError('Absent completion context contains data')
        return None
    value = inputs.packet(kind, packet)
    if kind not in {'sources', 'runtime_settings'} and (
            value.get('source_id') != row['source_id'] or value.get('wave_id') != row['wave_id']):
        raise ValueError('Frozen completion context owner mismatch')
    return packet


def _store(connection, current, generation, kind, originals):
    from app import console_read_models as rm
    rows = []
    for identity, payload in originals.items():
        source, wave, packet, valid = None, None, None, True
        if payload is not None:
            source, wave = payload.get('s'), payload.get('w')
            try:
                value = inputs.packet(kind, payload)
                source, wave = value.get('source_id'), value.get('wave_id')
                packet = dict(completion_input_version=inputs.VERSION, completion_input=value)
                if kind == 'transfer_dispatch_batches' and 'completion_text_version' in payload:
                    # Preserve the exact first-image descriptor, including an
                    # explicitly pending reference. Do not repair it later.
                    from app import console_completion_texts as texts
                    reference = payload.get('completion_text_ref')
                    if type(payload['completion_text_version']) is int and payload['completion_text_version'] == texts.VERSION:
                        packet.update(completion_text_version=texts.VERSION,
                            completion_text_ref=texts.descriptor(reference) if reference is not None else None)
            except (ValueError, TypeError, KeyError, OverflowError, RecursionError):
                valid = False  # Unrelated unknown metadata does not abort this source's frame.
        rows.append(dict(tenant_id=current['tenant_id'], generation=generation, entity_type=kind,
            entity_id=identity, protocol=VERSION, present=payload is not None, valid=valid, member=False,
            source_id=source if type(source) is int and 0 < source < 2**63 else None,
            wave_id=wave if type(wave) is int and 0 < wave < 2**63 else None, payload_json=rm.dumps(packet)))
    if rows:
        connection.execute(copies.insert(), rows)  # Never overwrite the first image.


def _read_live(connection, current, kind, ids):
    from app import console_read_models as rm
    found = {}
    if ids:
        for identity, raw in connection.execute(select(rm.ledger.c.entity_id,
                func.substr(rm.ledger.c.payload_json, 1, _ledger_bound(kind)+1)).where(
                    rm.ledger.c.tenant_id == current['tenant_id'], rm.ledger.c.entity_type == kind,
                    rm.ledger.c.entity_id.in_(ids))):
            try:
                if len(raw) > _ledger_bound(kind): raise ValueError('Oversized applied input')
                payload = json.loads(raw)
                if not isinstance(payload, dict): raise ValueError('Invalid applied input')
                found[identity] = payload
            except (ValueError, TypeError, RecursionError):
                found[identity] = {}  # Known present but invalid, not an absent identity.
    return found


def begin(connection, current, source):
    """Freeze scalar settings and frontiers in the numeric frame's same TX."""
    from app import console_read_models as rm
    frames._check(connection, current)
    with connection.begin_nested():
        head = _head(connection, current)
        if head and (head['protocol'] != VERSION or head['capturing_generation']):
            raise rm.ProjectionUnavailable('Outro contexto captura insumos ou usa protocolo futuro.')
        if not membership.ready(connection, current):
            raise rm.ProjectionUnavailable('Pertencimento completo da conclusão ainda não está disponível.')
        frame = frames.begin(connection, current, source)
        generation = frame['generation']
        frontiers = {kind:connection.scalar(select(rm.ledger.c.entity_id).where(
            rm.ledger.c.tenant_id == current['tenant_id'], rm.ledger.c.entity_type == kind)
            .order_by(rm.ledger.c.entity_id.desc()).limit(1)) or 0 for kind in KINDS}
        for kind, identity in (('sources', source), ('runtime_settings', 1)):
            live = _read_live(connection, current, kind, [identity])
            if identity not in live:
                raise rm.ProjectionUnavailable('Metadados escalares da conclusão ainda não foram aplicados.')
            inputs.packet(kind, live[identity])
            _store(connection, current, generation, kind, live)
        connection.execute(jobs.insert().values(tenant_id=current['tenant_id'], generation=generation, protocol=VERSION,
            root_generation=current['generation'], source_id=source, state='CAPTURING', kind_index=0,
            frontiers_json=rm.dumps(frontiers), cursors_json=rm.dumps({kind:0 for kind in KINDS}),
            global_coverage=rm.scopes.configuration(connection)['source_ids'] is None))
        rm._upsert(connection, heads, dict(tenant_id=current['tenant_id'], protocol=VERSION, capturing_generation=generation),
            ('tenant_id',), ('protocol', 'capturing_generation'))
        frames._check(connection, current)
        return dict(_get(connection, current, generation))


def abort(connection, current, generation, error):
    """Invalidate only this private work, never a published report or AWS job."""
    job = _get(connection, current, generation)
    connection.execute(update(jobs).where(*_key(jobs, current, generation), jobs.c.protocol == VERSION,
        jobs.c.state.in_(('CAPTURING', 'SEALED'))).values(state='ABORTED', error_code=type(error).__name__[:80]))
    connection.execute(update(heads).where(heads.c.tenant_id == current['tenant_id'], heads.c.protocol == VERSION,
        heads.c.capturing_generation == generation).values(capturing_generation=None))
    frames._abort(connection, current, job['frame'], error)


def observe(connection, current, changes, previous):
    """First old image before normal Root ledger/facts replacement commits."""
    if not any(kind in KINDS for kind, _identity in changes):
        return 0
    head = _head(connection, current)
    if not head or head['protocol'] != VERSION or not head['capturing_generation']:
        return 0
    from app import console_read_models as rm
    generation = head['capturing_generation']
    try:
        job = _get(connection, current, generation)
    except rm.ProjectionUnavailable:
        return 0  # Preserve unknown/corrupt protocols instead of rewriting them.
    if job['state'] != 'CAPTURING':
        return 0
    try:
        with connection.begin_nested():
            frames._check(connection, current)
            if job['frame']['state'] == 'ABORTED':
                raise ValueError('Numeric frame aborted')
            written = 0
            for kind in KINDS:
                ids = [identity for entity, identity in changes if entity == kind and identity <= job['frontiers'][kind]]
                saved = _rows(connection, current, generation, kind, ids)
                missing = [identity for identity in ids if identity not in saved]
                originals = {}
                for identity in missing:
                    raw = previous.get((kind, identity))
                    if raw is None:
                        originals[identity] = None
                    else:
                        try:
                            if len(raw) > _ledger_bound(kind): raise ValueError('Oversized previous input')
                            payload = json.loads(raw)
                            originals[identity] = payload if isinstance(payload, dict) else {}
                        except (ValueError, TypeError, RecursionError):
                            raise ValueError('Unreadable before-image')
                _store(connection, current, generation, kind, originals)
                written += len(originals)
            frames._check(connection, current)
        return written
    except Exception as error:
        abort(connection, current, generation, error)
        return 0  # Lost before-images cannot be retried at a newer point.


def lookup(connection, current, generation, kind, ids, *, _owned=False):
    """Freeze a bounded fixed-PK dependency page; sealed lookups only read."""
    from app import console_read_models as rm
    if (kind not in inputs.KINDS or not isinstance(ids, (list, tuple)) or len(ids) > 1000
            or any(type(identity) is not int or not 0 < identity < 2**63 for identity in ids)
            or len(set(ids)) != len(ids)):
        raise ValueError('Invalid completion context lookup')
    frames._check(connection, current, max(1, len(ids)))
    with connection.begin_nested():
        job = _get(connection, current, generation)
        if job['state'] not in {'CAPTURING', 'SEALED'} or job['frame']['state'] == 'ABORTED':
            raise rm.ProjectionUnavailable('Contexto da conclusão não está disponível.')
        saved = _rows(connection, current, generation, kind, ids)
        missing = [identity for identity in ids if identity not in saved]
        if missing:
            if job['state'] != 'CAPTURING' or kind not in KINDS:
                raise rm.ProjectionUnavailable('Dependência não foi congelada antes do selo.')
            eligible = [identity for identity in missing if identity <= job['frontiers'][kind]]
            live = _read_live(connection, current, kind, eligible)
            if not job['global_coverage'] and any(identity not in live for identity in missing):
                raise rm.ProjectionUnavailable('Cohort parcial não comprova ausência dessa dependência.')
            _store(connection, current, generation, kind, {identity:live.get(identity) for identity in missing})
            saved.update(_rows(connection, current, generation, kind, missing))
        try:
            output = {identity:_decode(saved[identity], kind) for identity in ids}
        except (ValueError, TypeError, KeyError, OverflowError, RecursionError) as error:
            raise rm.ProjectionUnavailable('Insumo congelado incompatível; contexto preservado.') from error
        if not job['global_coverage'] and not _owned and any(packet is None for packet in output.values()):
            # A reparent from outside a pilot can have a cohort-absent old
            # image, without proving that a foreign physical dependency did
            # not exist. Only source membership may discard that tombstone.
            raise rm.ProjectionUnavailable('Cohort parcial não comprova ausência dessa dependência.')
        if job['state'] == 'CAPTURING' and not _owned:
            from app import console_source_completion_watch
            console_source_completion_watch.observe_lookup(connection,current,generation,kind,output,source=job['source_id'])
        frames._check(connection, current, max(1, len(ids)))
        return output


def advance(connection, current, generation, *, limit=100):
    """Freeze one source-owned membership page; discarded candidates pay too."""
    from app import console_read_models as rm
    frames._check(connection, current, limit)
    with connection.begin_nested():
        job = _get(connection, current, generation)
        if job['state'] != 'CAPTURING' or job['kind_index'] == len(KINDS):
            raise rm.ProjectionUnavailable('Contexto não tem página de source pendente.')
        kind = KINDS[job['kind_index']]
        cursor, ceiling = job['cursors'][kind], job['frontiers'][kind]
        live = membership.rows
        ids = list(connection.scalars(select(live.c.entity_id).where(live.c.tenant_id == current['tenant_id'],
            live.c.entity_type == kind, live.c.source_id == job['source_id'], live.c.entity_id > cursor,
            live.c.entity_id <= ceiling).order_by(live.c.entity_id).limit(limit)))
        old = list(connection.scalars(select(copies.c.entity_id).where(*_key(copies, current, generation),
            copies.c.entity_type == kind, copies.c.source_id == job['source_id'], copies.c.entity_id > cursor,
            copies.c.entity_id <= ceiling).order_by(copies.c.entity_id).limit(limit)))
        selected = sorted(set(ids+old))[:limit]
        packets = lookup(connection, current, generation, kind, selected, _owned=True)
        members = [identity for identity, packet in packets.items()
            if packet is not None and packet['completion_input']['source_id'] == job['source_id']]
        if members:
            connection.execute(update(copies).where(*_key(copies, current, generation),
                copies.c.entity_type == kind, copies.c.entity_id.in_(members)).values(member=True))
        cursors = dict(job['cursors'])
        if selected: cursors[kind] = selected[-1]
        connection.execute(update(jobs).where(*_key(jobs, current, generation)).values(
            cursors_json=rm.dumps(cursors), kind_index=job['kind_index']+int(len(selected) < limit)))
        frames._check(connection, current, limit)
        return max(1, len(selected))


def close(connection, current, generation):
    """Owner closes after all requested dependencies; never a public proof."""
    from app import console_read_models as rm
    frames._check(connection, current)
    with connection.begin_nested():
        job = _get(connection, current, generation)
        if job['state'] != 'CAPTURING' or job['kind_index'] != len(KINDS) or job['frame']['state'] != 'SEALED':
            raise rm.ProjectionUnavailable('Contexto ou geometria ainda não terminou de congelar.')
        connection.execute(update(jobs).where(*_key(jobs, current, generation)).values(state='SEALED'))
        connection.execute(update(heads).where(heads.c.tenant_id == current['tenant_id'], heads.c.protocol == VERSION,
            heads.c.capturing_generation == generation).values(capturing_generation=None))
        frames._check(connection, current)


def wave_objects(connection, current, generation, wave_id, *, after=0, limit=100):
    """Freeze one restore-extrema dependency page, including foreign owners.

The original report filters objects by wave, not source/current revision.
The caller folds this page and persists the returned cursor atomically before
closing the context. This helper alone is not a dependency-closure certificate.
An incomplete capture cohort cannot certify missing foreign wave members.
"""
    from app import console_read_models as rm
    if (type(wave_id) is not int or not 0 < wave_id < 2**63
            or type(after) is not int or not 0 <= after < 2**63):
        raise ValueError('Invalid completion wave dependency cursor')
    frames._check(connection, current, limit)
    with connection.begin_nested():
        job = _get(connection, current, generation)
        sealed=job['state']=='SEALED'
        if sealed:
            from app import console_source_completion_replay as replay
            if not replay.owned(connection,current,generation):
                raise rm.ProjectionUnavailable('Dependências exigem contexto em captura ou replay histórico autorizado.')
        elif job['state'] != 'CAPTURING':
            raise rm.ProjectionUnavailable('Dependências de restore exigem contexto em captura.')
        if not job['global_coverage']:
            raise rm.ProjectionUnavailable('Cohort parcial não comprova pertencimento estrangeiro da wave.')
        wave = lookup(connection, current, generation, 'waves', [wave_id])[wave_id]
        if wave is None or wave['completion_input']['source_id'] != job['source_id']:
            raise ValueError('Restore dependency wave does not belong to this source')
        ceiling = job['frontiers']['objects']
        if after > ceiling:
            raise ValueError('Completion wave dependency cursor exceeds its frontier')
        live = membership.rows
        ids = [] if sealed else list(connection.scalars(select(live.c.entity_id).where(live.c.tenant_id == current['tenant_id'],
            live.c.entity_type == 'objects', live.c.wave_id == wave_id,
            live.c.entity_id > after, live.c.entity_id <= ceiling).order_by(live.c.entity_id).limit(limit)))
        old = list(connection.scalars(select(copies.c.entity_id).where(*_key(copies, current, generation),
            copies.c.entity_type == 'objects', copies.c.wave_id == wave_id,
            copies.c.entity_id > after, copies.c.entity_id <= ceiling).order_by(copies.c.entity_id).limit(limit)))
        selected = sorted(set(ids+old))[:limit]
        packets = lookup(connection, current, generation, 'objects', selected)
        items = {identity:packet for identity, packet in packets.items()
            if packet is not None and packet['completion_input']['wave_id'] == wave_id}
        frames._check(connection, current, limit)
        return dict(items=items, after=selected[-1] if selected else after,
            done=len(selected) < limit, processed=max(1, len(selected)))


def page(connection, current, generation, kind, *, after=0, limit=100):
    """Read frozen source members only, without loading unrelated before-images."""
    from app import console_read_models as rm
    if kind not in KINDS or type(after) is not int or not 0 <= after < 2**63:
        raise ValueError('Invalid completion context membership cursor')
    frames._check(connection, current, limit)
    job = _get(connection, current, generation)
    if job['state'] == 'ABORTED' or job['kind_index'] <= KINDS.index(kind):
        raise rm.ProjectionUnavailable('Pertencimento da source ainda não foi congelado.')
    ids = list(connection.scalars(select(copies.c.entity_id).where(*_key(copies, current, generation),
        copies.c.entity_type == kind, copies.c.member.is_(True), copies.c.entity_id > after)
        .order_by(copies.c.entity_id).limit(limit+1)))
    packets = lookup(connection, current, generation, kind, ids[:limit])
    if any(packet is None or packet['completion_input']['source_id'] != job['source_id'] for packet in packets.values()):
        raise rm.ProjectionUnavailable('Pertencimento congelado inválido; dados preservados.')
    return dict(items=packets, next_after=ids[limit-1] if len(ids) > limit else None)
