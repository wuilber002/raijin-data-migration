"""Exact slices of saved objects using Root's immutable archive index.

No new producer/flag/schema: this child reader inherits an explicitly promoted
saved report. Live objects and OFF remain separate legacy paths. Selection is
an indexed array-position seek, never OFFSET or whole-document JSON decoding.
"""
import json
import math
import time

from fastapi import HTTPException
from sqlalchemy import event, inspect, select, text
from sqlalchemy.engine import Engine
from sqlalchemy.exc import DBAPIError

from app import console_archive_reads as reads

MAX_PAGE = 1000
MAX_BYTES = 1_000_000
SECONDS = 2.0


def page(view, *, limit=100, offset=0, max_bytes=MAX_BYTES, deadline=None):
    """Preserve the existing four-field DTO and exact JSON values/order.

    Array offsets are indexed ordinals, not skipped SQL rows. Only selected
    member spans are decoded, including unknown/nested fields and long names.
    Oversize/incompatible evidence fails explicitly, never becomes a preview.
    """
    from app import console_read_models as rm
    deadline = time.monotonic() + SECONDS if deadline is None else deadline
    try:
        valid = (type(limit) is int and 1 <= limit <= MAX_PAGE
                 and type(offset) is int and 0 <= offset < 2**63
                 and type(max_bytes) is int and 1 <= max_bytes <= MAX_BYTES
                 and type(deadline) in (int, float) and math.isfinite(deadline))
    except OverflowError:
        valid = False
    if not valid:
        raise ValueError('Invalid saved object page/budget')

    def check():
        if time.monotonic() >= deadline:
            raise rm.ArchivePending('Prazo da página de objetos encerrado; nenhum recálculo iniciado.')

    check()
    root = view.node('objects_json')
    if root['kind'] != 'array':
        raise rm.ArchivePending('Lista histórica de objetos incompatível; evidência preservada.')
    total = root['items']
    result = dict(items=[], total=total, limit=limit, offset=offset)
    seen = min(offset, total)
    after = seen - 1 if seen else None
    remaining = min(limit, total - seen)
    charged = 0
    while remaining:
        check()
        selected = view.children('objects_json', after=after, seen=seen,
                                 limit=min(reads.MAX_PAGE, remaining))
        for node in selected['items']:
            check()
            size = node['end'] - node['start']
            # UTF-8 contains at least one byte/character. Reject before reading
            # any part of an item that cannot fit, even if the document is GBs.
            if size > max_bytes - charged:
                raise rm.ArchivePending('Página histórica excede o limite; reduza limit ou baixe o arquivo preservado.')
            chunks = []
            position = node['start']
            while position < node['end']:
                check()
                chunk = view.raw('objects_json', position, limit=min(reads.MAX_RAW, node['end'] - position))
                charged += len(chunk.encode('utf-8'))
                if not chunk or charged > max_bytes:
                    raise rm.ArchivePending('Página histórica excede o limite físico; arquivo original preservado.')
                chunks.append(chunk)
                position += len(chunk)
            try:
                value = json.loads(''.join(chunks), parse_float=rm._finite_json_float,
                                   parse_constant=rm._reject_json_constant)
                kind = ('object' if isinstance(value, dict) else 'array' if isinstance(value, list)
                        else 'string' if isinstance(value, str) else 'boolean' if type(value) is bool
                        else 'null' if value is None else 'number')
                if kind != node['kind']:
                    raise ValueError('Archived member differs from its indexed type')
            except (ValueError, TypeError, RecursionError, OverflowError) as error:
                raise rm.ArchivePending('Objeto histórico incompatível com o índice; evidência preservada.') from error
            result['items'].append(value)
            check()
        remaining -= len(selected['items'])
        after, seen = selected['next'], selected['seen']
        if after is None:
            break
    if len(result['items']) != min(limit, max(0, total - offset)):
        raise rm.ArchivePending('Página histórica sem cobertura íntegra; nenhuma linha omitida silenciosamente.')
    try:
        if len(json.dumps(result, ensure_ascii=False, allow_nan=False, separators=(',', ':')).encode('utf-8')) > max_bytes:
            raise ValueError('Oversized saved object response')
    except (ValueError, TypeError, UnicodeError, RecursionError, OverflowError) as error:
        raise rm.ArchivePending('Resposta histórica excede o envelope; reduza limit ou baixe o arquivo preservado.') from error
    check()
    return result


def read(session, wave, *, limit, offset):
    """None means OFF/live; an enabled saved reader NEVER falls back.

    Establish the PostgreSQL snapshot before the first route/owner query, and
    release it if not applicable. Never reset an inherited transaction. The
    report's existing whole-archive comparison gate covers its immutable child
    positions/bytes; this GET cannot approve, enqueue or reconstruct anything.
    """
    from app import main, console_read_models as rm, console_read_panels as panels
    from app import console_wave_report_publication as parents
    if panels.current(session) is not None or session.info.get('console_projection_validation'):
        return None
    if type(wave) is not int or not 0 < wave < 2**63:
        raise HTTPException(404, detail='Wave not found')
    bind = session.get_bind()
    owned = not session.in_transaction() and isinstance(bind, Engine) and bind.dialect.name == 'postgresql'
    if owned:
        session.connection(execution_options=dict(isolation_level='REPEATABLE READ', postgresql_readonly=True))
    connection = session.connection()

    def off():
        if owned:
            session.rollback()
        return None

    if not inspect(connection).has_table(rm.control.name):
        return off()
    if not rm.route_enabled(connection, 'wave-report', wave, fallback_global=True):
        return off()
    if connection.scalar(select(main.WaveRecoverySnapshot.wave_id).where(
            main.WaveRecoverySnapshot.wave_id == wave)) is None:
        return off()  # Current-wave objects have not been promoted by this child reader.
    try:
        if session.new or session.dirty or session.deleted:
            raise rm.ArchivePending('A página exige uma transação de leitura sem alterações pendentes.')
        if connection.dialect.name == 'postgresql':
            if (connection.get_isolation_level() not in {'REPEATABLE READ', 'SERIALIZABLE'}
                    or connection.scalar(text('SHOW transaction_read_only')) != 'on'):
                raise rm.ArchivePending('Reabra a página numa transação de leitura consistente; nenhuma transação foi reiniciada.')
            connection.execute(text("SET LOCAL lock_timeout='250ms'"))
            connection.execute(text('SET LOCAL max_parallel_workers_per_gather=0'))
        elif connection.dialect.name == 'sqlite' and not connection.connection.driver_connection.in_transaction:
            connection.exec_driver_sql('BEGIN')
        deadline = time.monotonic() + SECONDS

        def guard(_connection, cursor, statement, *_args):
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise rm.ArchivePending('Prazo da página histórica encerrado; nenhum recálculo iniciado.')
            if not statement.lstrip().lower().startswith(('select ', 'pragma ')):
                raise RuntimeError('Saved object reader attempted a write')
            if connection.dialect.name == 'postgresql':
                cursor.execute("SET LOCAL statement_timeout='%dms'" % max(1, int(remaining * 1000)))

        event.listen(connection, 'before_cursor_execute', guard)
        try:
            current, publication = main.published_wave_report_metadata(session, wave)
            # Reuse the bounded, attested parent validator: a metadata row
            # alone cannot bind a newly indexed archive to an older CURRENT
            # parent. This loads a <=2MB published preview, never the saved
            # objects/report/manifest originals or a current serializer.
            parent = parents.payload(connection, current, wave)
            if parent[parents.FIELD]['kind'] != 'SAVED':
                raise rm.ArchivePending('Objetos históricos aguardam o mesmo relatório preservado publicado.')
            with reads.View(connection, current, wave) as view:
                result = page(view, limit=limit, offset=offset, deadline=deadline)
            latest, final_publication = main.published_wave_report_metadata(session, wave)
            if ((latest['tenant_id'], latest['generation']) != (current['tenant_id'], current['generation'])
                    or final_publication != publication):
                raise rm.ArchivePending('A publicação histórica mudou durante a leitura; atualize novamente.')
            panels.note_http_read(parent['read_model'])
            return result
        finally:
            event.remove(connection, 'before_cursor_execute', guard)
    except (rm.ProjectionUnavailable, DBAPIError) as error:
        raise HTTPException(503, detail='Página histórica temporariamente indisponível; nenhum recálculo iniciado.',
                            headers={'Retry-After': '5'}) from error
    except (ValueError, TypeError, OverflowError, RecursionError) as error:
        raise HTTPException(422, detail='Página de objetos histórica inválida ou incompatível.') from error
