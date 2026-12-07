"""Durable, single-use consent to exclude missing import keys.

CSV delivery is recorded at the end of the response, not when its URL is
prepared. This proves server delivery, not that a browser saved a file to disk.
The explicit user acknowledgement is separate evidence. No AWS/OCI calls.
"""
import csv
from datetime import timedelta
import hashlib
import io
import json
from urllib.parse import quote
import uuid

from fastapi import HTTPException
from sqlalchemy import BigInteger, Column, DateTime, Integer, LargeBinary, MetaData, SmallInteger, String, Table, func, inspect, select, update

from app import import_discovery

TTL = timedelta(minutes=30)
MAX_CSV_BYTES = 32 * 1024**2
MAX_STORED_BYTES = 512 * 1024**2
MODES = {"import-pipeline", "prioritized-import"}
metadata = MetaData()
reports = Table("import_missing_reports", metadata,
    Column("id", String(36), primary_key=True),
    # Audit evidence survives deletion of a queued configuration/user/source.
    Column("source_id", BigInteger, nullable=False, index=True),
    Column("owner_id", BigInteger, nullable=False),
    Column("owner_label", String(128), nullable=False),
    Column("mode", String(24), nullable=False),
    Column("content_hash", String(64), nullable=False),
    Column("source_hash", String(64), nullable=False),
    Column("storage_class", String(64), nullable=False),
    Column("missing_hash", String(64), nullable=False),
    Column("selection_hash", String(64), nullable=False),
    Column("csv_hash", String(64), nullable=False),
    Column("csv_size_bytes", BigInteger, nullable=False),
    Column("csv_body", LargeBinary, nullable=False),
    Column("missing_count", Integer, nullable=False),
    Column("accepted_count", Integer, nullable=False),
    Column("accepted_bytes", BigInteger, nullable=False),
    Column("created_at", DateTime(timezone=True), nullable=False),
    Column("expires_at", DateTime(timezone=True), nullable=False),
    Column("delivered_at", DateTime(timezone=True)),
    Column("confirmed_at", DateTime(timezone=True)),
    Column("cancelled_at", DateTime(timezone=True)),
    Column("consumed_at", DateTime(timezone=True)),
    Column("configuration_id", BigInteger))
META = tuple(column for column in reports.c if column.name != "csv_body")


def register_tables(target):
    for table in metadata.sorted_tables:
        table.to_metadata(target)


def preflight_schema(connection, *, mandatory=False):
    """Catalog-only guard; a receipted report table must never be recreated."""
    catalog=inspect(connection)
    if not catalog.has_table(reports.name):
        if mandatory:raise ValueError('Missing import report schema is absent')
        return False
    columns={c['name']:c for c in catalog.get_columns(reports.name)}
    if set(columns)!=set(reports.c.keys()) or catalog.get_pk_constraint(reports.name)['constrained_columns']!=['id']:
        raise ValueError('Missing import report schema is incompatible')
    for expected in reports.c:
        actual=columns[expected.name];kind=expected.type;reflected=actual['type']
        compatible=isinstance(reflected,type(kind))
        if isinstance(kind,BigInteger) and connection.dialect.name=='sqlite':compatible=isinstance(reflected,Integer)
        if type(kind) is Integer:compatible=isinstance(reflected,Integer) and not isinstance(reflected,(BigInteger,SmallInteger))
        if isinstance(kind,String):compatible=compatible and reflected.length==kind.length
        if isinstance(kind,DateTime) and connection.dialect.name=='postgresql':compatible=compatible and reflected.timezone
        if not compatible or actual['nullable']!=expected.nullable:
            raise ValueError('Missing import report field type/nullability is incompatible')
    indices={index['name']:index for index in catalog.get_indexes(reports.name)}
    for expected in reports.indexes:
        actual=indices.get(expected.name)
        if not actual or actual['column_names']!=[c.name for c in expected.columns] or bool(actual.get('unique'))!=bool(expected.unique):
            raise ValueError('Missing import report index is incompatible')
        options=actual.get('dialect_options',{})
        if any(options.get(k) is not None for k in ('postgresql_where','sqlite_where')) or options.get('postgresql_using') not in (None,'btree'):
            raise ValueError('Missing import report index policy is incompatible')
    if catalog.get_foreign_keys(reports.name) or catalog.get_unique_constraints(reports.name):
        raise ValueError('Missing import report ownership constraints are incompatible')
    return True


def install_schema(connection):
    if preflight_schema(connection):return
    metadata.create_all(connection)
    preflight_schema(connection,mandatory=True)
def fingerprint(plan):
    return import_discovery.digest([[obj.id, obj.object_key, obj.version_id, obj.etag,
                                    int(obj.size_bytes or 0)] for obj in plan["objects"]])


def get(session, source_id, identity, actor, *, lock=False, audit_admin=False):
    query = select(*META).where(reports.c.id == identity, reports.c.source_id == source_id)
    if not audit_admin:
        query = query.where(reports.c.owner_id == actor)
    if lock:
        query = query.with_for_update()
    row = session.execute(query).mappings().first()
    if row is None:
        raise HTTPException(404, "Relatório de ausentes não encontrado para este usuário e source.")
    return row


def _current(row, source, payload, mode):
    from app import main as m
    if (row["mode"] != mode or row["cancelled_at"] or row["consumed_at"]
            or import_discovery.stamp(row["expires_at"]) <= m.utcnow()
            or row["content_hash"] != hashlib.sha256(payload.content.encode()).hexdigest()
            or row["source_hash"] != import_discovery.source_hash(source)
            or row["storage_class"] != m.normalize_storage_class_filter(payload.storage_class)):
        raise HTTPException(409, "O relatório expirou, foi utilizado ou a seleção mudou. Baixe e confirme um novo CSV.")


def _event(session, kind, row, *, detached_source=False, **extra):
    from app import main as m
    message = json.dumps(dict(report_id=row["id"], source_id=row["source_id"], user_id=row["owner_id"],
        user_label=row["owner_label"], csv_sha256=row["csv_hash"], content_sha256=row["content_hash"],
        excluded=row["missing_count"], accepted=row["accepted_count"], **extra), sort_keys=True)
    if detached_source:
        # Delivery is an independent audit fact, not a source command. Even
        # an Event FK would take a KEY SHARE lock on the operational source.
        # Keep its immutable source/report IDs in the payload and the report
        # table instead; confirmation/application retain ordinary FK links.
        session.add(m.Event(kind=kind, message=message))
    else:
        m.record_event(session, kind, message, source_id=row["source_id"])


def describe(row):
    return dict(report_id=row["id"], missing=row["missing_count"], objects=row["accepted_count"],
        bytes=row["accepted_bytes"], csv_size_bytes=row["csv_size_bytes"], expires_at=row["expires_at"],
        filename=f"raijin-source-{row['source_id']}-ausentes-{row['id']}.csv",
        download_url=f"/api/sources/{row['source_id']}/waves/missing-reports/{row['id']}.csv",
        delivered=bool(row["delivered_at"]), confirmed=bool(row["confirmed_at"]))


def prepare(session, source_id, payload, mode, actor, actor_label):
    from app import main as m
    if mode not in MODES:
        raise HTTPException(422, "Método de importação inválido.")
    source = m.wave_configurations.lock_source(session, source_id, nowait=True)
    m.active_source_or_409(session, source_id)
    import_discovery.validate(session, source, payload, actor=actor)
    plan = m.prioritized_wave_import_preview(session, source, payload)
    if not plan["missing"]:
        raise HTTPException(409, "Não há objetos ausentes; atualize a prévia.")
    now = m.utcnow()
    raw_hash = hashlib.sha256(payload.content.encode()).hexdigest()
    source_hash = import_discovery.source_hash(source)
    missing_hash = import_discovery.digest(plan["missing"])
    selected_hash = fingerprint(plan)
    selected_class = m.normalize_storage_class_filter(payload.storage_class)
    old = session.execute(select(*META).where(reports.c.source_id == source_id,
        reports.c.owner_id == actor, reports.c.mode == mode, reports.c.content_hash == raw_hash,
        reports.c.source_hash == source_hash, reports.c.storage_class == selected_class,
        reports.c.missing_hash == missing_hash, reports.c.selection_hash == selected_hash,
        reports.c.cancelled_at.is_(None), reports.c.consumed_at.is_(None), reports.c.expires_at > now)
        .order_by(reports.c.created_at.desc()).limit(1)).mappings().first()
    if old:
        return describe(old)
    output = io.StringIO(newline="")
    writer = csv.writer(output, lineterminator="\r\n")
    writer.writerow(["s3_uri", "motivo"])
    for key in plan["missing"]:
        # URI prefix prevents spreadsheet formulas; escaping preserves exact
        # keys (including Unicode, %, control characters) without CSV injection.
        writer.writerow([f"s3://{source.s3_bucket}/{quote(key, safe='/')}", "Não encontrado no discovery atual"])
    body = output.getvalue().encode("utf-8-sig")
    if len(body) > MAX_CSV_BYTES:
        raise HTTPException(413, "O CSV de ausentes excede 32 MiB; divida o arquivo de carga.")
    if session.bind.dialect.name == "postgresql":
        if not session.scalar(select(func.pg_try_advisory_xact_lock(818001625))):
            raise HTTPException(409, "Outro relatório está sendo preparado; tente baixar novamente em instantes.")
    used = session.scalar(select(func.coalesce(func.sum(reports.c.csv_size_bytes), 0)))
    if int(used) + len(body) > MAX_STORED_BYTES:
        raise HTTPException(409, "Limite de armazenamento dos relatórios atingido; solicite revisão da retenção ao administrador.")
    values = dict(id=str(uuid.uuid4()), source_id=source_id, owner_id=actor,
        owner_label=str(actor_label)[:128], mode=mode, content_hash=raw_hash, source_hash=source_hash,
        storage_class=selected_class, missing_hash=missing_hash, selection_hash=selected_hash,
        csv_hash=hashlib.sha256(body).hexdigest(), csv_size_bytes=len(body), csv_body=body,
        missing_count=len(plan["missing"]), accepted_count=len(plan["objects"]), accepted_bytes=plan["bytes"],
        created_at=now, expires_at=now+TTL, delivered_at=None, confirmed_at=None)
    session.execute(reports.insert().values(**values))
    _event(session, "IMPORT_MISSING_REPORT_PREPARED", values)
    session.commit()
    return describe(values)


def delivered(engine, source_id, identity, actor):
    """Called only after the CSV iterator reached its normal end."""
    from sqlalchemy.orm import Session
    from app import main as m
    with Session(engine) as session:
        # Lock only the report. A running pipeline may own the source row for
        # much longer than a small CSV takes to download. No reverse report
        # -> source lock (including indirect FK locks) is permitted here.
        if session.bind.dialect.name == "postgresql":
            session.execute(select(func.set_config('lock_timeout', '3000ms', True)))
            session.execute(select(func.set_config('statement_timeout', '10000ms', True)))
        row = get(session, source_id, identity, actor, lock=True)
        if row["cancelled_at"] or row["consumed_at"] or row["delivered_at"]:
            return
        session.execute(update(reports).where(reports.c.id == identity).values(delivered_at=m.utcnow()))
        _event(session, "IMPORT_MISSING_CSV_DELIVERED", row, detached_source=True,
               evidence="response-body-completed-not-disk-save")
        session.commit()


def confirm(session, source_id, identity, payload, mode, actor):
    from app import main as m
    source = m.wave_configurations.lock_source(session, source_id, nowait=True)
    row = get(session, source_id, identity, actor, lock=True)
    _current(row, source, payload, mode)
    if not row["delivered_at"]:
        raise HTTPException(409, "Baixe integralmente o CSV dos ausentes antes de confirmar a exclusão.")
    if not payload.accept_missing:
        if row["confirmed_at"]:
            session.execute(update(reports).where(reports.c.id == identity).values(confirmed_at=None))
            _event(session, "IMPORT_MISSING_CONSENT_WITHDRAWN", row)
        session.commit()
        return dict(confirmed=False, report_id=identity)
    if not row["confirmed_at"]:
        session.execute(update(reports).where(reports.c.id == identity).values(confirmed_at=m.utcnow()))
        _event(session, "IMPORT_MISSING_EXCLUSIONS_CONFIRMED", row,
               statement="Usuário declara ter baixado o CSV e autoriza excluir os ausentes desta configuração.")
    session.commit()
    return dict(confirmed=True, report_id=identity)


def authorize(session, source, payload, plan, mode, actor):
    if not plan["missing"]:
        if payload.missing_report_id or payload.accept_missing:
            raise HTTPException(409, "A lista de ausentes mudou; atualize a prévia antes de salvar.")
        return None
    if not payload.missing_report_id or not payload.accept_missing:
        raise HTTPException(409, "Há objetos ausentes. Baixe o CSV e confirme explicitamente a exclusão antes de salvar.")
    row = get(session, source.id, payload.missing_report_id, actor, lock=True)
    _current(row, source, payload, mode)
    if (not row["delivered_at"] or not row["confirmed_at"]
            or row["missing_hash"] != import_discovery.digest(plan["missing"])
            or row["selection_hash"] != fingerprint(plan)):
        raise HTTPException(409, "Download/aceite ausente ou lista alterada. Baixe e confirme um novo CSV.")
    return row


def consume(session, row, config):
    if row is None:
        return
    from app import main as m
    session.execute(update(reports).where(reports.c.id == row["id"]).values(
        consumed_at=m.utcnow(), configuration_id=config.id))
    parameters = json.loads(config.parameters_json)
    parameters.update(missing_report_id=row["id"], missing_report_sha256=row["csv_hash"],
        excluded_missing_objects=row["missing_count"], exclusion_accepted_by=row["owner_id"],
        exclusion_accepted_at=import_discovery.stamp(row["confirmed_at"]).isoformat())
    config.parameters_json = json.dumps(parameters, sort_keys=True)
    _event(session, "IMPORT_MISSING_EXCLUSIONS_APPLIED", row, configuration_id=config.id)


def cancel(session, source_id, identity, actor):
    from app import main as m
    m.wave_configurations.lock_source(session, source_id, nowait=True)
    row = get(session, source_id, identity, actor, lock=True)
    if row["consumed_at"]:
        raise HTTPException(409, "O relatório já foi usado; cancelar não desfaz uma configuração criada.")
    if not row["cancelled_at"]:
        session.execute(update(reports).where(reports.c.id == identity).values(cancelled_at=m.utcnow()))
        _event(session, "IMPORT_MISSING_REPORT_CANCELLED", row)
    session.commit()
    return dict(cancelled=True)
