"""Selection totals, not transfer progress; never aggregate the whole source.

New finite selections retain their accepted totals. Older finite selections
are reconstructed in grouped membership queries for the requested page.
Normal pipelines are counted once through an explicitly admitted calculation,
including their still eligible objects, never just their materialized waves.
"""
import json
from datetime import timedelta
from threading import Thread
from uuid import uuid4
from time import monotonic

from fastapi import HTTPException
from sqlalchemy import BigInteger, Boolean, Column, DateTime, MetaData, Table, delete, func, select, union_all, update
from sqlalchemy.orm import Session
from sqlalchemy.exc import DBAPIError

KEY = "_configuration_data"
PRIOR = "_previous_selection"
EPOCH = "_selection_epoch"
jobs = Table("configuration_total_jobs", MetaData(),
    Column("configuration_id", BigInteger, primary_key=True, autoincrement=False),
    Column("source_id", BigInteger, nullable=False),
    Column("failed", Boolean, nullable=False, default=False),
    Column("due", DateTime(timezone=True), nullable=False))
READ_BUDGET_SECONDS = 1.5


class TotalsBusy(HTTPException):
    def __init__(self):
        super().__init__(409, 'Outro cálculo de totais está em andamento; atualize a lista em instantes.')


def snapshot(objects, size_bytes):
    if any(type(value) is not int or value < 0 for value in (objects, size_bytes)):
        raise ValueError("Configuration totals must be non-negative integers")
    return {"objects": objects, "size_bytes": size_bytes}


def _stored(config, parameters):
    value = parameters.get(KEY)
    # Earlier dynamic P0 totals counted only the reserved prefix.
    if config.mode == 'dynamic' and parameters.get('pipeline_priority') == 0 and (
            not isinstance(value, dict) or not value.get('includes_unreserved')):
        return None
    return value


def persisted_for_page(configurations):
    """Read recorded selection totals only, without reconstructing inventory.

    Legacy callers retain reconstruction; the console requests missing totals
    separately under admission control.
    An import's recorded count is useful evidence, but it does not prove size.
    """
    results = {}
    for config in configurations:
        parameters = json.loads(config.parameters_json)
        stored = _stored(config, parameters)
        if isinstance(stored, dict) and all(type(stored.get(key)) is int and stored[key] >= 0
                                            for key in ("objects", "size_bytes")):
            results[config.id] = {**snapshot(stored["objects"], stored["size_bytes"]), "scope": "selection"}
            continue
        count = parameters.get("import_objects") if config.mode == "import-pipeline" else None
        if type(count) is not int or count < 0:
            count = None
        results[config.id] = {"objects": count, "size_bytes": None, "scope": "unavailable"}
    return results


def invalidate_open_normal_selections(session, source_id):
    """Import reservations changed; retain closed history, recount open scopes.

    The caller already holds the source lock. No object rows are read and no
    editable parameters/revision are changed.
    """
    from app import main as m, wave_configurations as configurations
    configs = session.scalars(select(m.WaveCreationConfiguration).join(m.DynamicPipelineRun,
        m.DynamicPipelineRun.id == m.WaveCreationConfiguration.pipeline_run_id).where(
        m.WaveCreationConfiguration.source_id == source_id,
        m.WaveCreationConfiguration.mode == "dynamic",
        m.DynamicPipelineRun.generation_completed_at.is_(None),
        m.DynamicPipelineRun.status.not_in(configurations.TERMINAL)))
    for config in configs:
        parameters = json.loads(config.parameters_json)
        if KEY in parameters:
            parameters[PRIOR] = parameters.pop(KEY)
        parameters[EPOCH] = uuid4().hex
        config.parameters_json = json.dumps(parameters, sort_keys=True)


def for_page(session, configurations):
    from app import main as m
    results, imports, waves = {}, {}, {}
    for config in configurations:
        parameters = json.loads(config.parameters_json)
        stored = _stored(config, parameters)
        if isinstance(stored, dict) and all(type(stored.get(key)) is int and stored[key] >= 0
                                            for key in ("objects", "size_bytes")):
            results[config.id] = {**snapshot(stored["objects"], stored["size_bytes"]), "scope": "selection"}
        else:
            results[config.id] = {"objects": None, "size_bytes": None, "scope": "unavailable"}
            if config.mode == "import-pipeline" and config.pipeline_run_id:
                imports[config.pipeline_run_id] = (config, parameters.get("import_objects"))
            elif not config.pipeline_run_id:
                waves[config.id] = config
    if not imports and not waves:
        return results
    reconstructed = {}
    started = monotonic()
    try:
        with session.begin_nested():
            old_timeout = (session.scalar(select(func.current_setting("statement_timeout")))
                           if session.bind.dialect.name == "postgresql" else None)

            def bounded(query):
                if old_timeout is not None:
                    remaining = max(1, int((READ_BUDGET_SECONDS - (monotonic() - started)) * 1000))
                    session.execute(select(func.set_config("statement_timeout", f"{remaining}ms", True)))
                return session.execute(query)

            if imports:
                rows = bounded(select(m.ImportPipelineItem.pipeline_run_id,
                    func.count(m.ImportPipelineItem.id), func.coalesce(func.sum(m.ObjectRecord.size_bytes), 0))
                    .join(m.ObjectRecord, m.ObjectRecord.id == m.ImportPipelineItem.object_id)
                    .where(m.ImportPipelineItem.pipeline_run_id.in_(imports))
                    .group_by(m.ImportPipelineItem.pipeline_run_id))
                found = {run_id: (int(count), int(size)) for run_id, count, size in rows}
                for run_id, (config, expected) in imports.items():
                    count, size = found.get(run_id, (0, 0))
                    # A recovered legacy run may have moved its membership.
                    # Keep the recorded count, but do not invent a zero size.
                    valid = type(expected) is not int or count == expected
                    reconstructed[config.id] = {"objects": count if valid else expected,
                        "size_bytes": size if valid else None, "scope": "selection"}
            if waves:
                rows = bounded(select(m.Wave.creation_configuration_id,
                    func.count(m.ObjectRecord.id), func.coalesce(func.sum(m.ObjectRecord.size_bytes), 0))
                    .join(m.ObjectRecord, m.ObjectRecord.wave_id == m.Wave.id)
                    .where(m.Wave.creation_configuration_id.in_(waves)).group_by(m.Wave.creation_configuration_id))
                for config in waves.values():
                    reconstructed[config.id] = {"objects": 0, "size_bytes": 0, "scope": "selection"}
                for config_id, count, size in rows:
                    reconstructed[config_id] = {"objects": int(count), "size_bytes": int(size), "scope": "selection"}
            if old_timeout is not None:
                session.execute(select(func.set_config("statement_timeout", old_timeout, True)))
    except DBAPIError as error:
        if getattr(error.orig, "sqlstate", None) != "57014":
            raise
        # The savepoint rolls back SET LOCAL too; leave the modal usable and
        # never turn an unavailable/expensive historical total into a zero.
        return results
    results.update(reconstructed)
    return results


def request_total(session, source_id, configuration_id):
    from app import main as m, wave_configurations as configurations
    config = configurations.get_owned(session, source_id, configuration_id)
    recorded = persisted_for_page([config])[config.id]
    if recorded["scope"] == "selection":
        return recorded
    if config.mode == "incremental":
        raise HTTPException(409, "Incremental summaries are calculated separately.")
    from sqlalchemy.dialects.postgresql import insert as pg_insert
    from sqlalchemy.dialects.sqlite import insert as sqlite_insert
    insert = pg_insert if session.bind.dialect.name == "postgresql" else sqlite_insert
    session.execute(insert(jobs).values(configuration_id=config.id, source_id=source_id,
        due=m.utcnow()).on_conflict_do_nothing(index_elements=[jobs.c.configuration_id]))
    failed = (jobs.c.configuration_id == config.id) & jobs.c.failed
    if session.scalar(select(jobs.c.failed).where(failed)):
        if not session.execute(update(jobs).where(failed, jobs.c.due <= m.utcnow())
                               .values(failed=False)).rowcount:
            raise HTTPException(503, "O cálculo não foi concluído; atualize a lista após cinco minutos.")
    previous = json.loads(config.parameters_json).get(PRIOR)
    if isinstance(previous, dict) and all(type(previous.get(k)) is int and previous[k] >= 0
                                          for k in ("objects", "size_bytes")):
        recorded = snapshot(previous["objects"], previous["size_bytes"])
    return {**recorded, "scope": "pending"}


def advance(engine):
    """One background job. Never hold a source lock across the inventory scan."""
    from app import main as m, maintenance
    with Session(engine) as session:
        job = session.execute(select(jobs).where(~jobs.c.failed, jobs.c.due <= m.utcnow())
            .order_by(jobs.c.due).limit(1)).first()
        if not job:
            return
        session.rollback()
        token = maintenance.admit(engine, "configuration-totals")
        if token is None:
            return
        where = (jobs.c.configuration_id == job.configuration_id) & (jobs.c.due == job.due)
        try:
            try:
                calculate(session, job.source_id, job.configuration_id, background=True)
                session.execute(delete(jobs).where(where))
            except (HTTPException, DBAPIError) as exc:
                session.rollback()
                if getattr(exc, 'status_code', None) == 404:
                    session.execute(delete(jobs).where(where))
                else:
                    delay = 10 if isinstance(exc, TotalsBusy) else 300
                    session.execute(update(jobs).where(where).values(
                        due=m.utcnow()+timedelta(seconds=delay), failed=not isinstance(exc, TotalsBusy)))
                    print("configuration total deferred", job.configuration_id, type(exc).__name__, flush=True)
            session.commit()
        finally:
            session.rollback()
            maintenance.finish(engine, token, "configuration-totals")


def start(engine, stop):
    def run():
        while not stop.wait(5):
            try:
                from app import express_monitor
                express_monitor.advance(engine)
            except Exception as exc:
                print("express monitor:", type(exc).__name__, flush=True)
            try:
                advance(engine)
            except Exception as exc:
                print("configuration totals worker:", type(exc).__name__, flush=True)
    thread = Thread(target=run, name="configuration-totals", daemon=True)
    thread.start()
    return thread


def calculate(session, source_id, configuration_id, *, background=False):
    """One finite DB aggregate and an atomic metadata snapshot, no cloud calls.

    The background worker locks only for publication and rechecks the selection.
    A timeout leaves the previous snapshot/parameters untouched.
    """
    from fastapi import HTTPException
    from app import main as m, wave_configurations as configurations

    if not background:
        configurations.lock_source(session, source_id, nowait=True)
    config = configurations.get_owned(session, source_id, configuration_id)
    parameters = json.loads(config.parameters_json)
    stored = _stored(config, parameters)
    if isinstance(stored, dict) and all(type(stored.get(key)) is int and stored[key] >= 0
                                       for key in ("objects", "size_bytes")):
        return {**stored, "scope": "selection"}
    if session.bind.dialect.name == "postgresql":
        # Only one expensive legacy/normal selection aggregate per database,
        # including requests from different browser/API processes.
        if not session.scalar(select(func.pg_try_advisory_xact_lock(0x5241494A494E544F))):
            raise TotalsBusy()
    run = session.get(m.DynamicPipelineRun, config.pipeline_run_id) if config.pipeline_run_id else None
    if run and run.planner_version == m.express_import.PLANNER and config.mode == 'dynamic':
        # P0 reserves only a page ahead. Its membership includes the active
        # and delivered waves *and* pending reservations. The discovery
        # predicate already excludes open reservations, so the two paths
        # are disjoint under this single statement snapshot.
        obj, item = m.ObjectRecord, m.ImportPipelineItem
        aggregate = select(func.count().label('files'),
                           func.coalesce(func.sum(obj.size_bytes), 0).label('volume'))
        query = (aggregate.select_from(item).join(obj, obj.id == item.object_id)
                 .where(item.pipeline_run_id == run.id, obj.source_id == source_id))
        if not run.generation_completed_at and run.status not in configurations.TERMINAL:
            remaining = aggregate.where(obj.wave_id.is_(None), *m.discovered_object_filters(
                source_id, m.pipeline_prefixes.selection(session, run), run.selection_storage_class))
            parts = union_all(query, remaining).subquery()
            query = select(func.sum(parts.c.files), func.sum(parts.c.volume))
    elif run and m.import_pipeline_run(run):
        query = select(func.count(m.ImportPipelineItem.id), func.coalesce(func.sum(m.ObjectRecord.size_bytes), 0))\
            .join(m.ObjectRecord, m.ObjectRecord.id == m.ImportPipelineItem.object_id)\
            .where(m.ImportPipelineItem.pipeline_run_id == run.id)
    else:
        membership = select(m.Wave.id).where(m.Wave.source_id == source_id,
            m.Wave.pipeline_run_id == run.id if run else m.Wave.creation_configuration_id == config.id)
        # A single OR across membership and correlated exclusion checks forced
        # PostgreSQL to consider the entire source. Aggregate each access path
        # separately (wave_id vs source/state) under one statement snapshot.
        own = m.ObjectRecord.wave_id.in_(membership)
        aggregate = select(func.count().label('files'),
            func.coalesce(func.sum(m.ObjectRecord.size_bytes), 0).label('volume'))
        query = aggregate.where(m.ObjectRecord.source_id == source_id, own)
        if run and not run.generation_completed_at and run.status not in configurations.TERMINAL:
            # NULL wave_id is eligible. A rediscovered member must count once.
            eligible = aggregate.where(own.is_not(True), *m.discovered_object_filters(
                source_id, m.pipeline_prefixes.selection(session, run), run.selection_storage_class))
            parts = union_all(query, eligible).subquery()
            query = select(func.sum(parts.c.files), func.sum(parts.c.volume))
    try:
        with session.begin_nested():
            old_timeout = (session.scalar(select(func.current_setting("statement_timeout")))
                           if session.bind.dialect.name == "postgresql" else None)
            if old_timeout is not None:
                session.execute(select(func.set_config("statement_timeout", "120s" if background else "15000ms", True)))
            count, size = session.execute(query).one()
            if old_timeout is not None:
                session.execute(select(func.set_config("statement_timeout", old_timeout, True)))
    except DBAPIError as error:
        if getattr(error.orig, "sqlstate", None) == "57014":
            raise HTTPException(503, "O cálculo atingiu o limite de tempo; atualize a lista para tentar novamente.") from error
        raise
    expected = parameters.get("import_objects")
    if run and m.import_pipeline_run(run) and type(expected) is int and count != expected:
        raise HTTPException(409, "A lista histórica foi movida para outro pipeline; não há tamanho original comprovado.")
    if background:
        configurations.lock_source(session, source_id, nowait=True)
        original = (config.revision, config.pipeline_run_id, config.parameters_json)
        session.refresh(config)
        if original != (config.revision, config.pipeline_run_id, config.parameters_json):
            raise TotalsBusy()
    parameters.pop(PRIOR, None)
    parameters[KEY] = {**snapshot(int(count), int(size)), "computed_at": m.utcnow().isoformat()}
    if config.mode == 'dynamic' and run and run.planner_version == m.express_import.PLANNER:
        parameters[KEY]['includes_unreserved'] = True
    config.parameters_json = json.dumps(parameters, sort_keys=True)
    session.flush()
    return {**parameters[KEY], "scope": "selection"}
