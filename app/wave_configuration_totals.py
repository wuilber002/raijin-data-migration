"""Selection totals, not transfer progress; never aggregate the whole source.

New finite selections retain their accepted totals. Older finite selections
are reconstructed in grouped membership queries for the requested page.
Normal pipelines are counted once through an explicitly admitted calculation,
including their still eligible objects, never just their materialized waves.
"""
import json
from time import monotonic

from fastapi import HTTPException
from sqlalchemy import func, select, union_all
from sqlalchemy.exc import DBAPIError

KEY = "_configuration_data"
READ_BUDGET_SECONDS = 1.5


class TotalsBusy(HTTPException):
    def __init__(self):
        super().__init__(409, 'Outro cálculo de totais está em andamento; atualize a lista em instantes.')


def snapshot(objects, size_bytes):
    if any(type(value) is not int or value < 0 for value in (objects, size_bytes)):
        raise ValueError("Configuration totals must be non-negative integers")
    return {"objects": objects, "size_bytes": size_bytes}


def persisted_for_page(configurations):
    """Read recorded selection totals only, without reconstructing inventory.

    Legacy callers retain reconstruction; the console requests missing totals
    separately under admission control.
    An import's recorded count is useful evidence, but it does not prove size.
    """
    results = {}
    for config in configurations:
        parameters = json.loads(config.parameters_json)
        stored = parameters.get(KEY)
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
            parameters.pop(KEY)
            config.parameters_json = json.dumps(parameters, sort_keys=True)


def for_page(session, configurations):
    from app import main as m
    results, imports, waves = {}, {}, {}
    for config in configurations:
        parameters = json.loads(config.parameters_json)
        stored = parameters.get(KEY)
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


def calculate(session, source_id, configuration_id):
    """One finite DB aggregate and an atomic metadata snapshot, no cloud calls.

    This is an admitted POST, not list/refresh work. The source lock excludes
    concurrent materialization/configuration changes while taking the selection.
    A timeout leaves the previous snapshot/parameters untouched.
    """
    from fastapi import HTTPException
    from app import main as m, wave_configurations as configurations

    configurations.lock_source(session, source_id, nowait=True)
    config = configurations.get_owned(session, source_id, configuration_id)
    parameters = json.loads(config.parameters_json)
    stored = parameters.get(KEY)
    if isinstance(stored, dict) and all(type(stored.get(key)) is int and stored[key] >= 0
                                       for key in ("objects", "size_bytes")):
        return {**stored, "scope": "selection"}
    if session.bind.dialect.name == "postgresql":
        # Only one expensive legacy/normal selection aggregate per database,
        # including requests from different browser/API processes.
        if not session.scalar(select(func.pg_try_advisory_xact_lock(0x5241494A494E544F))):
            raise TotalsBusy()
    run = session.get(m.DynamicPipelineRun, config.pipeline_run_id) if config.pipeline_run_id else None
    if run and m.import_pipeline_run(run):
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
                session.execute(select(func.set_config("statement_timeout", "15000ms", True)))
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
    parameters[KEY] = {**snapshot(int(count), int(size)), "computed_at": m.utcnow().isoformat()}
    config.parameters_json = json.dumps(parameters, sort_keys=True)
    session.flush()
    return {**parameters[KEY], "scope": "selection"}
