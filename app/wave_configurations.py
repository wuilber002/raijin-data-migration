"""Source-scoped configuration history and ordered pipeline admission.

All writers lock the source before reading run/configuration state. No cloud
calls, restore resubmission, or existing wave parameter updates happen here.
"""
from __future__ import annotations

import hashlib
import json
import re
import unicodedata

from fastapi import HTTPException
from pydantic import BaseModel, ConfigDict, Field, field_validator
from sqlalchemy import and_,delete,func,or_,select
from sqlalchemy.exc import DBAPIError

from app import wave_configuration_totals as data_totals
from app import import_pipeline_pool,console_pipeline_order as ordering

TERMINAL = ("COMPLETED", "HISTORICAL")
UNITS = {"MB": 1024**2, "GB": 1024**3, "TB": 1024**4}
SOURCE_BUSY_CODE = "SOURCE_CONFIGURATION_BUSY"
FUTURE_WAVE_NAME = "future_wave_name"
CURRENT_DESCRIPTION = "current_description"


class DescribedWaveConfiguration(BaseModel):
    description: str = Field(default="", max_length=500)

    @field_validator("description")
    @classmethod
    def normalize_description(cls, value: str) -> str:
        if any(char in value for char in ("\x00", "\r", "\n")):
            raise ValueError("Description must be a single line of text")
        return value.strip()


class NamedWaveConfiguration(DescribedWaveConfiguration):
    wave_name: str = Field(default="", max_length=64)

    @field_validator("wave_name")
    @classmethod
    def normalize_wave_name(cls, value: str) -> str:
        if not value.strip():
            return ""
        ascii_name = unicodedata.normalize("NFKD", value).encode("ascii", "ignore").decode("ascii")
        name = re.sub(r"[^a-z0-9]+", "-", ascii_name.lower()).strip("-")
        if not name:
            raise ValueError("Wave name must contain at least one letter or digit")
        return name


class ConfigurationEdit(NamedWaveConfiguration):
    model_config = ConfigDict(extra="forbid")
    revision: int = Field(ge=1, strict=True)
    max_bytes: int = Field(ge=1, le=10 * 1024**4, strict=True)
    size_unit: str = Field(pattern=r"^(MB|GB|TB)$")
    restore_days: int = Field(ge=1, le=30, strict=True)
    restore_tier: str = Field(pattern=r"^(BULK|STANDARD)$")
    transfer_strategy: str = Field(pattern=r"^(AFTER_ALL_RESTORED|AS_OBJECTS_AVAILABLE)$")


def lock_source(session, source_id, *, nowait=False, allow_reference_inserts=False):
    from app import main as m
    # NO KEY UPDATE serializes edits without blocking Raiju FK checks.
    allow_reference_inserts |= "packing_deadline" in session.info
    try:
        source = session.scalar(select(m.Source).where(m.Source.id == source_id)
                                .with_for_update(nowait=nowait, key_share=allow_reference_inserts)
                                .execution_options(populate_existing=True))
    except DBAPIError as error:
        if getattr(error.orig, 'sqlstate', None) == '55P03' and "packing_deadline" not in session.info:
            raise HTTPException(409, "Source is materializing or changing a configuration; refresh and try again",
                                headers={"X-Raijin-Error-Code": SOURCE_BUSY_CODE}) from error
        raise
    if source is None:
        raise HTTPException(404, "Source not found")
    return source


def predecessor(session, run):
    from app import main as m
    if run.planner_version == m.express_import.PLANNER:
        return None
    return session.scalar(_predecessor_query(run.source_id, run.queue_position or run.id, run.id,
                                             m.import_pipeline_run(run)))


def _predecessor_query(source_id, rank, identity, imported):
    from app import main as m
    position=ordering.rank(m.DynamicPipelineRun.__table__)
    query=select(m.DynamicPipelineRun.id).where(
        m.DynamicPipelineRun.source_id == source_id,
        m.DynamicPipelineRun.planner_version.is_distinct_from(m.express_import.PLANNER),
        or_(position<rank,and_(position==rank,m.DynamicPipelineRun.id<identity)),
        m.DynamicPipelineRun.scheduled_restores.is_(True),
        m.DynamicPipelineRun.status.not_in(TERMINAL),
    )
    if imported:query=query.where(~import_pipeline_pool.can_yield(m.DynamicPipelineRun))
    return query.order_by(position,m.DynamicPipelineRun.id).limit(1)


def incremental_holds(session, configurations, runs):
    """Reuse scheduler predicates in one metadata statement per incremental page."""
    from app import main as m
    ids = [run.id for config in configurations if config.mode == m.incremental_pipeline.CHILD_MODE
           and (run := runs.get(config.pipeline_run_id)) and run.status not in TERMINAL
           and m.import_pipeline_run(run)]
    if not ids:
        return {}
    model = m.DynamicPipelineRun
    owner = model.__table__.alias('listed_run')
    args = owner.c.source_id, ordering.rank(owner), owner.c.id
    prior = _predecessor_query(*args, True).correlate(owner).scalar_subquery()
    blocked = import_pipeline_pool.blocker_query(*args).order_by(
        ordering.rank(model.__table__), model.id).limit(1).correlate(owner).scalar_subquery()
    rows = session.execute(select(owner.c.id, prior, blocked).where(owner.c.id.in_(ids)))
    return {identity: (head, blocker) for identity, head, blocker in rows}


def configuration_for_run(session, run):
    from app import main as m
    return session.scalar(select(m.WaveCreationConfiguration).where(
        m.WaveCreationConfiguration.pipeline_run_id == run.id).execution_options(populate_existing=True))


def custom_wave_name(configuration):
    """Read the effective name for the next wave, including on recovery."""
    stored = json.loads(configuration.parameters_json) if configuration else {}
    return stored.get(FUTURE_WAVE_NAME, stored.get("wave_name", ""))


def admit_run(session, run, *, allow_reference_inserts=False, preparation_job_id=None):
    """Serialize materialization, edits, deletion and creation on the same source."""
    from app import main as m
    source = lock_source(session, run.source_id, nowait=allow_reference_inserts,
                         allow_reference_inserts=allow_reference_inserts)
    # A run may have been edited/deleted while this transaction waited.
    if session.scalar(select(m.DynamicPipelineRun.id).where(m.DynamicPipelineRun.id == run.id)) is None:
        return False
    session.refresh(run)
    if run.planner_version == m.express_import.PLANNER:
        # The regular FIFO scheduler must never materialize a reserved P0.
        return False
    if source.archived_at or run.status in TERMINAL or (source.migration_project and source.migration_project.status=='PAUSED'):
        return False
    config = configuration_for_run(session, run)
    if config is not None and config.mode == m.incremental_pipeline.CHILD_MODE:
        from app import express_priority
        if source.status == 'PAUSED' or not source.migration_project or source.migration_project.archived_at:
            return False
        permitted, approved = express_priority.dispatch_scope(session, lock=True)
        if not permitted:
            # Only the one-file reconciliation transaction may materialize.
            # Scheduler calls have no preparation ID, even on a staging build.
            scope = express_priority.preparation_scope(session, lock=True)
            inc = m.incremental_pipeline
            if (scope is None or preparation_job_id is None or not scope.matches_source(source)
                    or not session.scalar(select(inc.batch_runs.c.run_id).join(
                        inc.batches, inc.batches.c.job_id == inc.batch_runs.c.job_id).where(
                            inc.batch_runs.c.run_id == run.id, inc.batch_runs.c.priority == 0,
                            inc.batches.c.job_id == preparation_job_id, inc.batches.c.state == 'LISTED',
                            inc.batches.c.request_id == scope.request_id))):
                return False
        if approved is not None and (source.id != approved.source_id
                                     or not approved.matches(session, required_run_id=run.id)):
            return False
    if predecessor(session, run) is not None:
        if run.status!='NEEDS_ATTENTION' and not session.scalar(select(m.Wave.id).where(m.Wave.pipeline_run_id==run.id).limit(1)):
            run.status = "QUEUED"
        return False
    if import_pipeline_pool.blocker(session,run) is not None:
        if run.status!='NEEDS_ATTENTION':m.refresh_dynamic_pipeline_run(session,run)
        return False
    # An import waiting for shared slots has not started. Activation occurs
    # atomically with its first wave, not during a harmless admission probe.
    if config is not None and config.activated_at is None and not m.import_pipeline_run(run):
        config.activated_at = m.utcnow()
    return True


def remaining(session, run):
    """Existence only, respecting the same selector as actual materialization."""
    from app import main as m
    if m.import_pipeline_run(run):
        return session.scalar(select(m.ImportPipelineItem.id).where(
            m.ImportPipelineItem.pipeline_run_id == run.id,
            m.ImportPipelineItem.wave_id.is_(None)).limit(1)) is not None
    return session.scalar(select(m.ObjectRecord.id).where(
        *m.discovered_object_filters(run.source_id, m.pipeline_prefixes.selection(session, run), run.selection_storage_class),
    ).limit(1)) is not None


def seal_generation(session, run):
    from app import main as m
    if run.generation_completed_at is None and not remaining(session, run):
        run.generation_completed_at = m.utcnow()
        m.record_event(session, "WAVE_CONFIGURATION_GENERATION_COMPLETED",
                       f"Pipeline run #{run.id} created its last wave; configuration is now read-only.",
                       source_id=run.source_id)


def record(session, source, mode, payload, *, run=None, waves=(), imported=None,
           total_objects=None, total_size_bytes=None):
    from app import main as m
    parameters = payload.model_dump() if hasattr(payload, "model_dump") else dict(payload)
    if not parameters.get("description"):
        parameters.pop("description", None)
    content = parameters.pop("content", None)
    if content is not None:
        parameters["import_sha256"] = hashlib.sha256(content.encode("utf-8")).hexdigest()
    if imported is not None:
        parameters["import_objects"] = imported
    if total_objects is not None and total_size_bytes is not None:
        parameters[data_totals.KEY] = data_totals.snapshot(total_objects, total_size_bytes)
    unit = parameters.get("size_unit") or best_unit(parameters.get("max_bytes", 0))
    if run is not None:
        parameters.update(run_parameters(run, unit))
    parameters["discovery_generation"] = int((run.discovery_generation if run else source.discovery_generation) or 0)
    config = m.WaveCreationConfiguration(
        source_id=source.id, mode=mode, pipeline_run_id=run.id if run else None,
        parameters_json=json.dumps(parameters, sort_keys=True),
        size_unit=unit,
        activated_at=None if run else m.utcnow(),
    )
    session.add(config)
    session.flush()
    for wave in waves:
        wave.creation_configuration_id = config.id
    if mode == "import-pipeline":
        data_totals.invalidate_open_normal_selections(session, source.id)
    m.record_event(session, "WAVE_CONFIGURATION_CREATED",
                   f"Configuration #{config.id} ({mode}) registered" +
                   (f" as pipeline run #{run.id}." if run else "."), source_id=source.id)
    return config


def best_unit(value):
    return next((unit for unit in ("TB", "GB", "MB") if value and value % UNITS[unit] == 0), "MB")


def run_parameters(run, unit):
    return {"max_bytes": run.target_max_bytes, "size_unit": unit,
            "restore_days": run.restore_days, "restore_tier": run.restore_tier,
            "transfer_strategy": run.transfer_strategy,
            "prefix": run.selection_prefix, "storage_class": run.selection_storage_class,
            "discovery_generation": run.discovery_generation,
            "max_objects": run.max_objects, "target_transfer_seconds": run.target_transfer_seconds}


def page_wave_counts(session, configurations, *, runs=None):
    """Count waves per page in at most two grouped queries, preserving ownership rules."""
    from app import main as m
    requested_runs = {config.pipeline_run_id for config in configurations if config.pipeline_run_id}
    if runs is not None:
        run_ids = set(runs) & requested_runs
    elif requested_runs:
        run_ids = set(session.scalars(select(m.DynamicPipelineRun.id)
            .where(m.DynamicPipelineRun.id.in_(requested_runs))).all())
    else:
        run_ids = set()
    run_for_config = {config.id: config.pipeline_run_id if config.pipeline_run_id in run_ids else None
                      for config in configurations}
    config_ids = {config.id for config in configurations if run_for_config[config.id] is None}
    by_run = dict(session.execute(select(m.Wave.pipeline_run_id, func.count(m.Wave.id))
        .where(m.Wave.pipeline_run_id.in_(run_ids)).group_by(m.Wave.pipeline_run_id)).all()) if run_ids else {}
    by_config = dict(session.execute(select(m.Wave.creation_configuration_id, func.count(m.Wave.id))
        .where(m.Wave.creation_configuration_id.in_(config_ids))
        .group_by(m.Wave.creation_configuration_id)).all()) if config_ids else {}
    return {config.id: int(by_run.get(run_for_config[config.id], 0) if run_for_config[config.id] is not None
                           else by_config.get(config.id, 0)) for config in configurations}


_RUN_UNSET = object()


def describe(session, config, source, *, totals=None, persisted_only=False, wave_count=None,
             run=_RUN_UNSET, defer_editability=False, incremental=None, prefetched_holds=None,
             preparation_scope=_RUN_UNSET):
    from app import main as m
    if run is _RUN_UNSET:
        run = session.get(m.DynamicPipelineRun, config.pipeline_run_id) if config.pipeline_run_id else None
    parameters = json.loads(config.parameters_json)
    parameters.pop(data_totals.KEY, None)
    parameters.pop(data_totals.PRIOR, None)
    parameters.pop(data_totals.EPOCH, None)
    future_name = parameters.pop(FUTURE_WAVE_NAME, None)
    description = parameters.pop(CURRENT_DESCRIPTION, None)
    initial = dict(parameters)
    if description is not None:
        parameters["description"] = description
    if future_name is not None:
        parameters["wave_name"] = future_name
    if run:
        parameters.update(run_parameters(run, config.size_unit))
        if m.import_pipeline_run(run) and "import_objects" not in parameters:
            if persisted_only and totals and totals.get("scope") == "selection":
                parameters["import_objects"] = totals["objects"]
            elif persisted_only:
                # Distinguish an unknown historical count from an empty import;
                # the UI already renders null as an unrecorded value.
                parameters["import_objects"] = None
            elif not persisted_only:
                parameters["import_objects"] = session.scalar(select(func.count(m.ImportPipelineItem.id)).where(
                    m.ImportPipelineItem.pipeline_run_id == run.id)) or 0
    if wave_count is None:
        wave_count = session.scalar(select(func.count(m.Wave.id)).where(
            m.Wave.pipeline_run_id == run.id if run else m.Wave.creation_configuration_id == config.id)) or 0
    # Existing terminal runs need no inventory probe. Legacy active runs are
    # checked again under lock on edit; merely reading this list never mutates.
    closed = bool(run and (run.generation_completed_at or run.status in TERMINAL))
    express = bool(run and run.planner_version == m.express_import.PLANNER)
    continuous = bool(not express and run and run.scheduled_restores and config.mode in {"dynamic", "import-pipeline"})
    eligible = bool(continuous and not closed and not source.archived_at)
    editable = (None if eligible and defer_editability else
                bool(eligible and remaining(session, run)))
    if prefetched_holds is not None:
        queued_behind, pool_blocker = prefetched_holds
    else:
        queued_behind = predecessor(session, run) if run and run.status not in TERMINAL else None
        pool_blocker=import_pipeline_pool.blocker(session,run) if run and run.status not in TERMINAL else None
    # Also includes the head awaiting its first controller admission. A GET
    # or a completed predecessor is not evidence that processing has begun.
    queued = bool(continuous and run.status not in TERMINAL and not config.activated_at and not wave_count)
    data = dict(totals if totals is not None else data_totals.for_page(session, [config])[config.id])
    incremental_fields = {}
    if config.mode == m.incremental_pipeline.MODE:
        incremental_fields['incremental'] = incremental
        scope = (m.express_priority.preparation_scope(session)
                 if preparation_scope is _RUN_UNSET else preparation_scope)
        if scope is not None:
            matches = (scope.matches_configuration(source, parameters)
                       and (not incremental or incremental.get('current_preparation')))
            incremental_fields['preparation_mode'] = 'SINGLE_USE' if matches else 'OUT_OF_SCOPE'
        data = dict(scope='latest_listing',
                    objects=incremental['observed_objects'] if incremental else None,
                    size_bytes=incremental['observed_bytes'] if incremental else None)
    # A root-file routing boundary is the entire private object key.
    if (config.mode in (m.incremental_pipeline.MODE, m.incremental_pipeline.CHILD_MODE)
            and parameters.get('selection') == 'EXACT_KEY' and '/' not in parameters['approved_prefix']):
        for snapshot in (parameters, initial):
            for field in ('prefix_uri', 'approved_prefix', 'prefix'):
                snapshot.pop(field, None)
    return {"id": config.id, "source_id": config.source_id, "mode": config.mode,
            **incremental_fields,
            "pipeline_run_id": config.pipeline_run_id, "revision": config.revision,
            "created_at": config.created_at, "updated_at": config.updated_at,
            "activated_at": config.activated_at, "legacy": config.legacy,
            "parameters": parameters, "initial_parameters": initial,
            "wave_count": wave_count, "data_totals": data,
            "status": ("QUEUED" if queued else run.status if run else
                       m.incremental_pipeline.lifecycle(incremental)
                       if config.mode == m.incremental_pipeline.MODE else "GENERATED"),
            "queued_behind_run_id": queued_behind, "can_edit": editable,
            **({"edit_check_on_save": True} if editable is None else {}),
            "source_blocked_by_run_id":pool_blocker,
            "scheduling_policy":"EXPRESS_IMPORT" if express else "SOURCE_IMPORT_POOL" if run and m.import_pipeline_run(run) else "SOURCE_FIFO",
            "can_delete": not express and queued and not source.archived_at,
            "generation_completed_at": (run.generation_completed_at if run else
                                        None if config.mode == m.incremental_pipeline.MODE else config.created_at),
            "read_only_reason": ("Only continuous pipelines can be edited" if not continuous else
                                 "Source is deactivated" if source.archived_at else
                                 "Editability has not been checked" if editable is None else
                                 "All waves have already been created" if closed or not editable else None)}


def get_owned(session, source_id, config_id):
    from app import main as m
    config = session.scalar(select(m.WaveCreationConfiguration).where(
        m.WaveCreationConfiguration.id == config_id,
        m.WaveCreationConfiguration.source_id == source_id))
    if config is None:
        raise HTTPException(404, "Wave configuration not found for this source")
    return config


def edit(session, source_id, config_id, payload):
    from app import main as m
    source = lock_source(session, source_id, nowait=True)
    m.active_source_or_409(session, source_id)
    config = get_owned(session, source_id, config_id)
    session.refresh(config)
    if payload.revision != config.revision:
        raise HTTPException(409, "Configuration changed; refresh before editing")
    run = session.get(m.DynamicPipelineRun, config.pipeline_run_id) if config.pipeline_run_id else None
    if run and run.planner_version == m.express_import.PLANNER:
        raise HTTPException(409, "P0_IMPORT_HELD")
    if run is None or not run.scheduled_restores or config.mode not in {"dynamic", "import-pipeline"} or run.status in TERMINAL or run.generation_completed_at or not remaining(session, run):
        raise HTTPException(409, "Only continuous configurations with waves still to create can be edited")
    previous_name = custom_wave_name(config)
    before = {**run_parameters(run, config.size_unit), "wave_name": previous_name}
    # Omitted fields preserve the current values. Empty strings explicitly
    # clear them without overwriting the original configuration history.
    stored = json.loads(config.parameters_json)
    changes = {}
    if "wave_name" in payload.model_fields_set and payload.wave_name != previous_name:
        changes[FUTURE_WAVE_NAME] = payload.wave_name
    previous_description = stored.get(CURRENT_DESCRIPTION, stored.get("description", ""))
    if "description" in payload.model_fields_set and payload.description != previous_description:
        changes[CURRENT_DESCRIPTION] = payload.description
    if changes:
        config.parameters_json = json.dumps({**stored, **changes}, sort_keys=True)
    run.target_max_bytes = payload.max_bytes
    run.restore_days, run.restore_tier = payload.restore_days, payload.restore_tier
    run.transfer_strategy = payload.transfer_strategy
    run.target_transfer_seconds, _ = m.automatic_dynamic_duration_limit(payload.restore_days)
    config.size_unit = payload.size_unit
    config.revision += 1
    config.updated_at = m.utcnow()
    m.record_event(session, "WAVE_CONFIGURATION_UPDATED", json.dumps({
        "configuration_id": config.id, "revision": config.revision,
        "before": before, "after": {**run_parameters(run, config.size_unit), "wave_name": custom_wave_name(config)},
        "scope": "future_waves_only"}, sort_keys=True), source_id=source_id)
    session.flush()
    return describe(session, config, source)


def remove(session, source_id, config_id, revision):
    from app import main as m
    source = lock_source(session, source_id, nowait=True)
    m.active_source_or_409(session, source_id)
    config = get_owned(session, source_id, config_id)
    session.refresh(config)
    if config.revision != revision:
        raise HTTPException(409, "Configuration changed; refresh before removing")
    description = describe(session, config, source)
    if not description["can_delete"]:
        raise HTTPException(409, "Only queued configurations that have never started can be removed")
    run = session.get(m.DynamicPipelineRun, config.pipeline_run_id)
    if session.scalar(select(m.PipelineRecovery.original_run_id).where(
        (m.PipelineRecovery.original_run_id == run.id) | (m.PipelineRecovery.successor_run_id == run.id)).limit(1)):
        raise HTTPException(409, "Recovery history must be preserved")
    m.record_event(session, "WAVE_CONFIGURATION_REMOVED", json.dumps({
        "configuration_id": config.id, "pipeline_run_id": run.id,
        "parameters": description["parameters"], "import": description["initial_parameters"],
    }, sort_keys=True), source_id=source_id)
    session.execute(delete(m.ImportPipelineItem).where(m.ImportPipelineItem.pipeline_run_id == run.id))
    if config.mode == "import-pipeline":
        data_totals.invalidate_open_normal_selections(session, source_id)
    session.delete(config)
    session.flush()
    session.delete(run)
