"""Queue projection for admitted incremental work. No per-object reads."""
from collections import defaultdict
import json
from math import isfinite

from sqlalchemy import func, select

from app import express_decisions, incremental_pipeline as inc, wave_configuration_totals

SCOPE = 'express/queue'
MAX_RUNS = 256
MAX_WAVES = 512
METRICS = ('objects', 'bytes', 'confirmed_objects', 'confirmed_bytes', 'failed_objects',
           'failed_bytes', 'in_flight_objects', 'leased_objects')


def read(session, health):
    """Only the global promoted Queue consumes this private point."""
    from app import console_read_models as models, restore_slack
    from app.main import RuntimeSettings
    # Queue already checked scope, membership, heartbeat and capture health.
    # The budget and Queue detail have separate savepoints. A failure can
    # leave either half behind even when the physical samples are unchanged.
    c, s = models.control.c, models.snapshots.c
    budget = models.snapshots.alias('budget').c
    matches_budget = select(budget.version).where(
        budget.tenant_id == s.tenant_id, budget.scope_type == restore_slack.SCOPE,
        budget.scope_id == 0, budget.contract_version == s.contract_version,
        budget.generation == s.generation, budget.version == s.version,
        budget.computed_at == s.computed_at, restore_slack.not_superseded(budget)).exists()
    limit = 512 * 1024
    point = session.execute(select(s.computed_at, func.substr(s.payload_json, 1, limit + 1),
                                   s.generation, s.version, matches_budget,
                                   select(RuntimeSettings.max_throughput_mbps)
                                   .where(RuntimeSettings.id == 1).scalar_subquery())
        .select_from(models.snapshots.join(models.control, s.tenant_id == c.tenant_id))
        .where(c.id == models.generation_context.slot(), c.baseline_complete.is_(True),
               c.generation == health['generation'], s.generation == c.generation,
               s.contract_version == models.CONTRACT_VERSION, s.version.between(0, c.version),
               s.scope_type == SCOPE, s.scope_id == 0)).first()
    if point is None:
        return dict(state='PREPARING')
    stamp, raw, generation, version, paired, bandwidth_limit = point
    try:
        payload = json.loads(raw, parse_float=models._finite_json_float,
                             parse_constant=models._reject_json_constant) if len(raw) <= limit else None
    except (ValueError, RecursionError):
        return dict(state='ERROR')
    if not isinstance(payload, dict):
        return dict(state='ERROR')
    basis = payload.pop('budget_sample_basis', None)
    rate = payload.pop('budget_conservative_mbps', None)
    basis_limit = {}
    if 'budget_bandwidth_limit_mbps' in payload:
        basis_limit['bandwidth_limit_mbps'] = payload.pop('budget_bandwidth_limit_mbps')
    if payload.get('state') not in ('READY', 'LIMIT'):
        return dict(state=payload.get('state', 'ERROR'))
    now = models.now()
    published = restore_slack.timestamp(stamp)
    payload['published_at'] = published.isoformat()
    try:
        expiry = restore_slack.timestamp(payload.get('budget_valid_until'))
    except (ValueError, TypeError, OverflowError, OSError):
        expiry = None
    reason = payload.get('budget_reason')
    if (health['availability'] != 'AVAILABLE' or not expiry or (not paired and reason != 'AT_RISK')
            or not published <= now < expiry <= published + restore_slack.TTL):
        payload.pop('risk_partial', None)
        return dict(payload, state='STALE', minimum_slack_seconds=None,
                    budget_reason='STALE_BUDGET', critical_window=None, observed_rates=None)
    if not paired:
        # Keep the last warning until its original expiry, not the rates
        # or the worker allocation from an unconfirmed publication.
        payload.update(state='STALE', risk_recalculation_pending=True,
                       minimum_slack_seconds=None, observed_rates=None)
    if reason in ('OBSERVED', 'RECOVERING') and not restore_slack.valid_observation_lifetime(
            dict(observed_at=payload.get('observed_at'), valid_until=expiry, sample_basis=basis),
            published_at=published):
        # A previously stored projection may outlive its physical input.
        return dict(payload, minimum_slack_seconds=None, budget_reason='UNKNOWN_BUDGET',
                    observed_rates=None)
    rates = payload.get('observed_rates')
    if rate is None and isinstance(rates, dict):
        rate = rates.get('conservative')
    basis_limit['conservative_mbps'] = rate
    if reason in ('OBSERVED', 'RECOVERING'):
        if (not restore_slack.observed_rate_valid(dict(basis_limit, sample_basis=basis))
                or (rates is not None and (not isinstance(rates, dict) or rates.get('conservative') != rate))):
            return dict(payload, minimum_slack_seconds=None, budget_reason='UNKNOWN_BUDGET',
                        observed_rates=None)
    if (reason in ('OBSERVED', 'RECOVERING', 'AT_RISK')
            and restore_slack.bandwidth_limit_changed(basis_limit, bandwidth_limit)):
        if reason != 'AT_RISK':
            return dict(payload, minimum_slack_seconds=None, budget_reason='BANDWIDTH_LIMIT_CHANGED',
                        observed_rates=None)
        # A lower limit cannot clear a known risk. Retain the last warning.
        payload.update(risk_recalculation_pending=True, observed_rates=None,
                       minimum_slack_seconds=None)
    if reason in ('OBSERVED', 'RECOVERING') or (reason == 'AT_RISK' and paired and basis):
        # Positive capacity must not appear current after a sample arrives
        # or is corrected. Read three indexed lane measurements at most,
        # once per global panel, and never expose that internal basis.
        samples = restore_slack.recent_samples(session.connection()) if basis else []
        if len(samples) != restore_slack.SAMPLES or restore_slack.sample_basis(samples) != basis:
            if reason != 'AT_RISK':
                return dict(payload, minimum_slack_seconds=None, budget_reason='NEW_INPUT',
                            observed_rates=None)
            # A newer sample is not evidence the restore risk has cleared.
            payload.update(risk_recalculation_pending=True, observed_rates=None,
                           minimum_slack_seconds=None)
    return dict(payload, budget_remaining_ms=int((expiry - now).total_seconds() * 1000),
                budget_point=f'{generation}:{version}:{published.isoformat()}')


def _summary(rows):
    result = {key: sum(row[key] for row in rows) for key in METRICS}
    workers = [row.get('active_raijus') for row in rows]
    result['active_raijus'] = sum(workers) if all(value is not None for value in workers) else None
    decisions = (row.get('decision') for row in rows)
    result['decision'] = max(filter(None, decisions), key=lambda value: value['observed_at'], default=None)
    holds = (row.get('recent_hold') for row in rows)
    hold = max(filter(None, holds), key=lambda value: value['observed_at'], default=None)
    result['recent_hold'] = hold
    for key in ('objects', 'bytes'):
        total, done = result[key], result['confirmed_' + key]
        if not 0 <= done <= total or not 0 <= result['failed_' + key] <= total - done:
            raise ValueError('Inconsistent delivery totals')
        result[key + '_percent'] = 100 * done / total if total else None
    return result


def prepare(view, budget, stamp):
    from app import main as m, console_read_models as models, restore_slack
    if models.scopes.configuration(view.connection)['source_ids'] is not None:
        return dict(state='PARTIAL_SCOPE')
    capacity = dict(observed_at=stamp, budget_valid_until=budget.get('valid_until'),
                    minimum_slack_seconds=budget['minimum_slack_seconds'],
                    budget_reason=('RECOVERING' if budget['reason'] == 'OBSERVED'
                                   and budget['healthy_samples'] < 2 else budget['reason']))
    if budget['reason'] == 'OBSERVED' and (
            not restore_slack.valid_observation_lifetime(budget, published_at=stamp)
            or not restore_slack.observed_window_valid(budget)):
        capacity.update(minimum_slack_seconds=None, budget_reason='UNKNOWN_BUDGET')
    if capacity['budget_reason'] in ('OBSERVED', 'RECOVERING', 'AT_RISK') and budget.get('sample_basis'):
        capacity['budget_sample_basis'] = budget.get('sample_basis')
    if capacity['budget_reason'] in ('OBSERVED', 'RECOVERING', 'AT_RISK'):
        capacity['budget_conservative_mbps'] = budget.get('conservative_mbps')
        if 'bandwidth_limit_mbps' in budget:
            capacity['budget_bandwidth_limit_mbps'] = budget['bandwidth_limit_mbps']
    # A warming or incomplete estimate cannot show residual capacity as
    # measured zero. These published rates describe the lane, not admission.
    if capacity['budget_reason'] in ('OBSERVED', 'AT_RISK'):
        rates = {name: budget.get(name + '_mbps') for name in ('conservative', 'protected', 'free')}
        if (all(type(rate) in (int, float) and isfinite(rate) and rate >= 0 for rate in rates.values())
                and rates['conservative'] > 0):
            capacity['observed_rates'] = rates
    if budget['reason'] == 'AT_RISK':
        from app.express_shadow import critical_window
        from app.restore_slack import timestamp
        if budget.get('pending_uncertainty'):
            capacity.update(risk_partial=True, minimum_slack_seconds=None)
            capacity.pop('observed_rates', None)
        expiry = timestamp(budget.get('valid_until'))
        if expiry is not None and stamp < expiry:
            window = critical_window(budget, stamp, timestamp(budget.get('sample_at')), expiry, stamp)
            if window:
                capacity['critical_window'] = {field: window[field] for field in (
                    'window_expires_at', 'cumulative_bytes', 'conservative_mbps')}
    config, source, wave = m.WaveCreationConfiguration, m.Source, m.Wave
    project, settings = m.MigrationProject, m.RuntimeSettings
    run, links = m.DynamicPipelineRun, inc.batch_runs.c
    # Select whole batches, never only their pending blocks. Otherwise every
    # completed block would shrink both the denominator and the OCI progress.
    active = select(links.job_id).join(run, run.id == links.run_id).where(
        links.priority == 0, run.status.not_in(('COMPLETED', 'HISTORICAL')))
    rows = view.connection.execute(select(config.id, config.source_id, config.pipeline_run_id,
        config.parameters_json, source.migration_project_id, links.job_id,
        project.id.label('owner_id'), project.status.label('project_status'),
        project.archived_at.label('project_archived'),
        project.continuous_transfer_drain_requested.label('project_drain'),
        source.status.label('source_status'), source.continuous_transfer_drain_requested.label('source_drain'),
        select(settings.continuous_transfer_drain_requested).where(settings.id == 1)
            .scalar_subquery().label('global_drain'))
        .select_from(inc.batch_runs).join(config, config.pipeline_run_id == links.run_id)
        .join(source, source.id == config.source_id)
        .outerjoin(project, project.id == source.migration_project_id)
        .where(config.mode == inc.CHILD_MODE, source.archived_at.is_(None), links.job_id.in_(active))
        .order_by(config.id.desc()).limit(MAX_RUNS + 1)).all()
    if len(rows) > MAX_RUNS:
        return dict(state='LIMIT', **capacity)
    owners = {row.id: (row.source_id, row.pipeline_run_id) for row in rows}
    members = defaultdict(list)
    paused = defaultdict(list)
    if rows:
        waves = view.connection.execute(select(wave.id, wave.creation_configuration_id,
            wave.source_id, wave.pipeline_run_id, wave.active_transfer_workers, wave.status)
            .where(wave.creation_configuration_id.in_(owners))
            .limit(MAX_WAVES + 1)).all()
        if len(waves) > MAX_WAVES:
            return dict(state='LIMIT', **capacity)
        view.preload_groups('wave', [w.id for w in waves])
        decisions = express_decisions.latest(view.connection, [w.id for w in waves])
        holds = express_decisions.latest(view.connection, [w.id for w in waves], holds_only=True)
        for w in waves:
            if owners[w.creation_configuration_id] != (w.source_id, w.pipeline_run_id):
                raise ValueError('Invalid incremental wave owner')
            # Admission may be paused while an existing lease settles. Keep
            # the activity counters and timestamped decision history intact.
            if w.status == 'PAUSED':
                paused[w.creation_configuration_id].append(w.id)
            totals = view.totals('wave', w.id, all_revisions=True)
            totals['decision'] = decisions.get(w.id)
            totals['recent_hold'] = holds.get(w.id)
            totals['leased_objects'] = view.groups('wave', w.id).get('queue:LEASED', {}).get('objects', 0)
            # Worker allocations and queue projection can be sampled on
            # different turns. Do not claim a worker without a recorded lease.
            workers = w.active_transfer_workers
            totals['active_raijus'] = (workers if type(workers) is int
                                        and 0 <= workers <= totals['leased_objects'] else None)
            members[w.creation_configuration_id].append(totals)

    pipelines, batches = defaultdict(list), defaultdict(list)
    batch_pauses, owner_holds = defaultdict(list), {}
    for row in rows:
        params = json.loads(row.parameters_json)
        if params['pipeline_priority'] != 0 or params['incremental_job_id'] != row.job_id:
            raise ValueError('Inconsistent Express batch membership')
        key = (row.migration_project_id, row.source_id, params['parent_configuration_id'])
        if key not in owner_holds:
            owner_holds[key] = [reason for reason, held in (
                ('PROJECT_MISSING', row.owner_id is None),
                ('PROJECT_ARCHIVED', row.project_archived is not None),
                ('PROJECT_PAUSED', row.project_status == 'PAUSED'),
                ('PROJECT_DRAIN', row.project_drain),
                ('SOURCE_PAUSED', row.source_status == 'PAUSED'),
                ('SOURCE_DRAIN', row.source_drain),
            ) if held]
        selected = params[wave_configuration_totals.KEY]
        # Each reconciliation block owns a disjoint selection, including work
        # outside the materialized horizon. Count this denominator only once.
        block = _summary(members[row.id])
        if block['objects'] > selected['objects'] or block['bytes'] > selected['size_bytes']:
            raise ValueError('Wave exceeds its selection')
        block.update(objects=selected['objects'], bytes=selected['size_bytes'])
        batch_key = (*key, row.job_id)
        batches[batch_key].append(block)
        batch_pauses[batch_key].extend(paused[row.id])
    for batch_key, blocks in batches.items():
        pipelines[batch_key[:3]].append(dict(job_id=batch_key[3],
            paused_wave_ids=sorted(batch_pauses[batch_key]), **_summary(blocks)))
    groups = [dict(project_id=project, source_id=source_id, configuration_id=parent,
                   owner_holds=owner_holds[project, source_id, parent],
                   batches=jobs, **_summary(jobs))
              for (project, source_id, parent), jobs in pipelines.items()]
    return dict(state='READY', pipelines=groups, paused_wave_count=sum(map(len, paused.values())),
                global_drain=rows[0].global_drain if rows else None, **_summary(groups), **capacity)
