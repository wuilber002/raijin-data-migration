"""Explicit report rollout: original comparison, short final fence, flags.

Individual rollback wins over a source/global policy. A validated source may
serve future waves through the same bounded reader: missing parents are 503,
never implicit legacy queries. No HTTP reader starts comparison or activation.
"""

import hashlib
import time
from contextlib import contextmanager

from sqlalchemy import event, exists, select

from app import console_current_report_inputs as inputs
from app import console_wave_report_publication as publication
from app import console_wave_report_reference as current_reference

FAMILY = 'wave-report'
SOURCE_FAMILY = 'wave-report-source'
WRITER_SECONDS = 2.0


def _flag(connection, current, family, identity):
    from app import console_read_models as rm
    return connection.execute(select(rm.routes).where(rm.routes.c.tenant_id == rm.route_owner(current),
        rm.routes.c.route == family, rm.routes.c.scope_id == identity)).mappings().first()


def enabled(connection, current, wave):
    """PK metadata only; explicit wave False beats all inherited True flags."""
    from app import main
    flag = _flag(connection, current, FAMILY, wave)
    if flag is not None: return bool(flag['enabled'])
    owner = connection.scalar(select(main.Wave.source_id).where(main.Wave.id == wave))
    source = _flag(connection, current, SOURCE_FAMILY, owner) if owner is not None else None
    if source is not None: return bool(source['enabled'])
    global_flag = _flag(connection, current, FAMILY, 0)
    return bool(global_flag and global_flag['enabled'])


def _ready(connection, current, body):
    from app import console_read_models as rm, console_wave_report_frames as frames
    if (current['state'] != 'SHADOW' or not current['capture_enabled'] or not current['baseline_complete']
            or current['consecutive_failures'] or not frames.enabled(connection, current)
            or current_reference.pending(connection, current, body[publication.FIELD]['source_id'])
            or 'REPORT_PUBLICATION_PENDING' in body['read_model']['reason_codes']):
        raise rm.ProjectionUnavailable('Aguarde a consolidação e a fonte estabilizarem antes da promoção do relatório.')


def _body_hash(body):
    from app import console_read_models as rm
    return hashlib.sha256(rm.dumps({name: value for name, value in body.items() if name != 'read_model'}).encode('ascii')).hexdigest()


def _remaining(deadline):
    from app import console_read_models as rm
    remaining = deadline-time.monotonic()
    # Both independent comparators require at least .01 seconds. Never renew
    # the deadline with max(minimum, remaining), or turn exhaustion into a
    # misleading invalid-options error.
    if remaining < .01:
        raise rm.ProjectionUnavailable('Orçamento da comparação encerrado; nenhuma leitura promovida.')
    return remaining


def compare(engine, wave, *, max_bytes=inputs.DEFAULT_BYTES, budget_seconds=30):
    """Only the actually published parent may produce a rollout proof."""
    from app import console_read_models as rm, console_archive_reference as saved_reference
    rm.generation_context.require_active()
    inputs.options(wave, max_bytes, budget_seconds)
    deadline = time.monotonic()+budget_seconds
    with engine.connect() as connection:
        policy = inputs.Inputs(connection, wave, max_bytes=max_bytes, deadline=deadline); policy.policy()
        rm.generation_rebuild.require_idle(connection)
        current = rm.state(connection)
        body = publication.payload(connection, current, wave); _ready(connection, current, body)
        stamp, revision = dict(body[publication.FIELD]), body['read_model']['version']
    if stamp['kind'] == 'CURRENT':
        result = current_reference.compare_current(engine, wave, max_bytes=max_bytes,
            budget_seconds=_remaining(deadline))
        if result.get('state') != 'MATCH': return result
        if result.get('mode') != 'PUBLISHED_PARENT' or result.get('reference') != stamp:
            raise rm.ProjectionUnavailable('A publicação mudou durante a validação; repita antes de promover.')
    elif stamp['kind'] == 'SAVED':
        raw = {name: value for name, value in body.items() if name not in {'read_model', publication.FIELD}}
        result = saved_reference.compare_saved(engine, wave, candidate=raw, max_bytes=max_bytes,
            budget_seconds=_remaining(deadline))
        if result.get('state') != 'MATCH': return result
        # PROVIDED_CANDIDATE here is internally bound to a verified stored
        # parent; the gate never accepts a caller-supplied DTO or proof.
        if result.get('mode') != 'PROVIDED_CANDIDATE':
            raise rm.ProjectionUnavailable('Modo de comparação histórica incompatível; leitura não promovida.')
    else: raise rm.ProjectionUnavailable('Tipo de relatório incompatível; leitura não promovida.')
    with engine.connect() as connection:
        policy = inputs.Inputs(connection, wave, max_bytes=max_bytes, deadline=deadline); policy.policy()
        latest = publication.payload(connection, rm.state(connection), wave)
        _ready(connection, rm.state(connection), latest)
        if latest[publication.FIELD] != stamp or latest['read_model']['version'] != revision or _body_hash(latest) != _body_hash(body):
            raise rm.ProjectionUnavailable('O pai publicado mudou durante a comparação; nenhuma flag alterada.')
        policy.check()
    return dict(result, mode='PUBLISHED_PARENT', reference=stamp, parent_version=revision,
        parent_sha256=_body_hash(body), family=FAMILY, scope_id=wave, promoted=False)


def _write_flag(connection, current, family, identity, enabled, *, verified=False):
    from app import console_read_models as rm
    previous = _flag(connection, current, family, identity)
    # Explicit False must be inserted even with no per-wave row: it is an
    # override of inherited policy, not merely an UPDATE of an existing flag.
    version = current['version'] if verified else previous['verified_version'] if previous else -1
    # verified_at is NOT NULL in every supported schema. -1 is the sole
    # unverified sentinel; the timestamp still records the rollback action.
    at = rm.now() if verified or previous is None else previous['verified_at']
    rm._upsert(connection, rm.routes, dict(tenant_id=rm.route_owner(current), route=family, scope_id=identity,
        enabled=enabled, verified_version=version, verified_at=at), ('tenant_id', 'route', 'scope_id'),
        ('enabled', 'verified_version', 'verified_at'))


def _administration(engine):
    from app import console_generation_admin as admin
    return admin.admitted(engine, component='console-report-rollout')


@contextmanager
def _writer(engine):
    """No admitted original scan may extend the short Root-lock deadline."""
    from app import console_read_models as rm, console_archive_normalize as policy
    with _administration(engine), rm.projection_transaction(engine) as connection:
        deadline = time.monotonic()+WRITER_SECONDS
        policy._policy(connection, WRITER_SECONDS)
        def check():
            remaining = deadline-time.monotonic()
            if remaining <= 0:
                raise rm.ProjectionUnavailable('Orçamento de ativação encerrado; nenhuma configuração alterada.')
            return remaining
        def guard(_connection, cursor, _statement, *_args):
            remaining = check()
            if connection.dialect.name == 'postgresql':
                cursor.execute("SET LOCAL statement_timeout='%dms'" % max(1, int(remaining*1000)))
        event.listen(connection, 'before_cursor_execute', guard)
        try:
            if not rm._lock(connection): raise rm.ProjectionUnavailable('Aguarde o checkpoint atual do Root.')
            rm.generation_rebuild.require_idle(connection)
            yield connection
            check()
        finally:
            event.remove(connection, 'before_cursor_execute', guard)


def configure_reader(engine, wave, *, promote=False, demote=False, max_bytes=inputs.DEFAULT_BYTES, budget_seconds=30):
    from app import console_read_models as rm
    rm.generation_context.require_active()
    if type(wave) is not int or not 0 <= wave < 2**63 or type(promote) is not bool or type(demote) is not bool or promote and demote:
        raise ValueError('Invalid report rollout scope/action')
    inputs.options(wave or 1, max_bytes, budget_seconds)
    if wave == 0: return configure_global(engine, promote=promote, demote=demote)
    if demote:
        with _writer(engine) as connection:
            from app import main
            if connection.scalar(select(main.Wave.id).where(main.Wave.id == wave)) is None:
                raise ValueError('Wave not found')
            _write_flag(connection, rm.state(connection), FAMILY, wave, False)
        return dict(family=FAMILY, scope_id=wave, enabled=False, promoted=False)
    result = compare(engine, wave, max_bytes=max_bytes, budget_seconds=budget_seconds)
    if result.get('state') != 'MATCH':
        if promote: raise rm.ProjectionUnavailable('Comparação não concluída/coerente; relatório não promovido.')
        return result
    if promote:
        with _writer(engine) as connection:
            current = rm.state(connection)
            body = publication.payload(connection, current, wave); _ready(connection, current, body)
            if body[publication.FIELD] != result['reference'] or body['read_model']['version'] != result['parent_version'] or _body_hash(body) != result['parent_sha256']:
                raise rm.ProjectionUnavailable('Prova não corresponde mais ao pai atual; nenhuma flag alterada.')
            _write_flag(connection, current, FAMILY, wave, True, verified=True)
    with engine.connect() as connection:
        active = enabled(connection, rm.state(connection), wave)
    return dict(result, promoted=promote, enabled=active)


def _producer_ready(connection, current):
    from app import console_read_models as rm, console_wave_report_frames as frames
    if (current['state'] != 'SHADOW' or not current['capture_enabled'] or not current['baseline_complete']
            or current['consecutive_failures'] or not frames.enabled(connection, current)):
        raise rm.ProjectionUnavailable('Preparo/captura do relatório ainda não está habilitado e concluído.')


def configure_source(engine, source, *, demote=False):
    """Adopt the validated algorithm for future waves of one captured source.

    The first activation requires explicit independent approval of every
    existing wave. Later ordinary data updates do not revoke algorithm rollout,
    just as updates to other promoted panels do not repeat inventory scans.
    """
    from app import main, console_read_models as rm
    rm.generation_context.require_active()
    if type(source) is not int or not 0 < source < 2**63 or type(demote) is not bool:
        raise ValueError('An exact source ID is required')
    with _writer(engine) as connection:
        current = rm.state(connection)
        if connection.scalar(select(main.Source.id).where(main.Source.id == source)) is None: raise ValueError('Source not found')
        if demote:
            _write_flag(connection, current, SOURCE_FAMILY, source, False)
        else:
            _producer_ready(connection, current)
            if not rm.scopes.source_allowed(connection, source) or current_reference.pending(connection, current, source):
                raise rm.ProjectionUnavailable('Fonte fora do cohort ou com mudanças pendentes; política não ativada.')
            previous = _flag(connection, current, SOURCE_FAMILY, source)
            approved = previous and previous['verified_at'] is not None and previous['verified_version'] >= 0
            if not approved:
                flag = rm.routes.alias('wave_approval')
                proof = exists(select(flag.c.scope_id).where(flag.c.tenant_id == rm.route_owner(current), flag.c.route == FAMILY,
                    flag.c.scope_id == main.Wave.id, flag.c.enabled.is_(True), flag.c.verified_version >= 0, flag.c.verified_at.is_not(None)))
                missing = connection.scalar(select(main.Wave.id).where(main.Wave.source_id == source, ~proof).order_by(main.Wave.id).limit(1))
                if missing is not None:
                    raise rm.ProjectionUnavailable(f'Valide/promova as waves existentes primeiro; wave #{missing} ainda não foi aprovada.')
            _write_flag(connection, current, SOURCE_FAMILY, source, True, verified=True)
    return dict(family=SOURCE_FAMILY, source_id=source, enabled=not demote, future_waves=not demote)


def configure_global(engine, *, promote=False, demote=False):
    from app import main, console_read_models as rm
    rm.generation_context.require_active()
    if type(promote) is not bool or type(demote) is not bool or promote and demote:
        raise ValueError('Invalid global report rollout action')
    with _writer(engine) as connection:
        current = rm.state(connection)
        if demote:
            _write_flag(connection, current, FAMILY, 0, False)
            return dict(family=FAMILY, scope_id=0, enabled=False, promoted=False)
        _producer_ready(connection, current)
        if rm.scopes.configuration(connection)['source_ids'] is not None:
            raise rm.ProjectionUnavailable('Ativação global exige cohort ALL; o piloto continua delimitado.')
        flags = rm.routes.alias('source_approval')
        proof = exists(select(flags.c.scope_id).where(flags.c.tenant_id == rm.route_owner(current), flags.c.route == SOURCE_FAMILY,
            flags.c.scope_id == main.Source.id, flags.c.enabled.is_(True), flags.c.verified_version >= 0, flags.c.verified_at.is_not(None)))
        missing = connection.scalar(select(main.Source.id).where(~proof).order_by(main.Source.id).limit(1))
        if missing is not None: raise rm.ProjectionUnavailable(f'Política da source #{missing} ainda não aprovada; ativação global recusada.')
        if rm.capture_namespace.pending(connection, current['tenant_id']):
            raise rm.ProjectionUnavailable('Existem mudanças pendentes; aguarde antes da ativação global.')
        if promote: _write_flag(connection, current, FAMILY, 0, True, verified=True)
        flag = _flag(connection, current, FAMILY, 0)
        active = bool(flag and flag['enabled'])
    return dict(family=FAMILY, scope_id=0, state='MATCH', matches=True,
        enabled=active, promoted=promote, future_sources=active)
