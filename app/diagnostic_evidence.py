"""Bounded operational metadata. No provider calls, inventory scans or repairs."""
import json
import math
from pathlib import Path
import re

from sqlalchemy import String, Text, func, select

CELL_LIMIT = 8192
SECRET_KEYS = {'password', 'authorization', 'cookie', 'set-cookie', 'par_url',
    'access_key_id', 'secret_access_key', 'session_token', 'token', 'credential',
    'signature', 'aws_secret_access_key', 'aws_session_token'}
SECRET_KEYS.update({'secret','private_key','client_secret','refresh_token','id_token',
    'access_token','security_token','aws_access_key_id','x-amz-security-token','x-amz-signature'})


def clean(value):
    if isinstance(value, dict):
        return {key: '[REDACTED]' if str(key).lower() in SECRET_KEYS or str(key).endswith('_encrypted')
                else clean(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [clean(item) for item in value]
    if not isinstance(value, str):
        return value
    value = value[:CELL_LIMIT]
    # Preserve structured stored JSON rather than relying on regex to redact
    # a nested bearer credential. Never decode an unbounded blob.
    if value.startswith('{') or re.match(r'^\[\s*(?:[\[{"0-9-]|true\b|false\b|null\b|\])',value):
        try:
            decoded = json.loads(value)
            return json.dumps(clean(decoded), ensure_ascii=False, separators=(',', ':'))
        except (ValueError, RecursionError):
            # Truncated JSON cannot be safely scrubbed by a text regex: an
            # incomplete quoted secret can contain whitespace/escaped quotes.
            return '[UNPARSEABLE_OR_TRUNCATED_JSON]'
    value = re.sub(r'(?i)https?://[^\s"\'<>]+', '[REDACTED_URL]', value)
    value = re.sub(r'(?i)\bBearer\s+[^\s"\',;]+', 'Bearer [REDACTED]', value)
    value = re.sub(r'\b(?:AKIA|ASIA)[A-Z0-9]{16}\b', '[REDACTED_ACCESS_KEY]', value)
    value = re.sub(r'(?i)(password|authorization|x-amz-security-token|x-amz-signature|'
        r'credential|signature|token|secret[_-]?access[_-]?key|access[_-]?key[_-]?id|'
        r'session[_-]?token)\s*["\']?\s*[:=]\s*["\']?[^\s&;,"\']+', r'\1=[REDACTED]', value)
    return value


def poll_evidence(row):
    """Legacy counters included normal polls. Never infer AWS failures or erase history."""
    if row.get("kind") == "POLL_RESTORE":
        row["failure_count_scope"] = "HISTORICAL_MAY_INCLUDE_POLLS"
        row["poll_signal"] = ("FAILED" if row.get("state") == "FAILED" else
            "LAST_ERROR_RECORDED" if row.get("error") else "NO_RECORDED_ERROR")
    return row


def rows(session, table, fields, *, order=None, predicate=None, limit=100):
    """SQL projection and cell cap BEFORE fetching; never load artifact bodies.

    LIMIT+1 proves truncation without COUNT(*). Missing fields are explicit;
    database schema failures are handled independently by the bundle collector.
    """
    columns = [table.c[name] for name in fields if name in table.c]
    projected = [func.substr(column, 1, CELL_LIMIT+1).label(column.name)
        if isinstance(column.type, (String, Text)) else column for column in columns]
    query = select(*projected)
    if predicate is not None:
        query = query.where(predicate)
    data = session.execute(query.order_by(*(order or [table.c.id.desc()])).limit(limit+1)).mappings().all()
    truncated = sorted({key for row in data[:limit] for key, value in row.items()
                        if isinstance(value, str) and len(value) > CELL_LIMIT})
    records = [clean(dict(row)) for row in data[:limit]]
    if table.name == 'tasks':
        for row in records:
            poll_evidence(row)
    return dict(available=True, rows=records,
        coverage=dict(returned=min(len(data), limit), limit=limit, more=len(data)>limit,
            order='explicit' if order else 'id_desc', cell_limit_chars=CELL_LIMIT,
            truncated_fields=truncated, missing_fields=sorted(set(fields)-set(table.c.keys()))))


def file_snapshot(path, fields=None, *, cap=131072):
    """Retain stale evidence with its timestamp; stale is not absent or healthy."""
    try:
        with Path(path).open(encoding='utf-8') as stream:
            body = stream.read(cap+1)
        if len(body)>cap:
            return dict(available=False, reason='EVIDENCE_FILE_TOO_LARGE')
        value = json.loads(body)
        if not isinstance(value, dict):
            raise ValueError('Unexpected evidence shape')
        if fields is not None:
            value = {key: value[key] for key in fields if key in value}
        return dict(available=True, evidence=clean(value))
    except FileNotFoundError:
        return dict(available=False, reason='HOST_EVIDENCE_NOT_YET_COLLECTED')
    except (OSError, ValueError):
        return dict(available=False, reason='EVIDENCE_FILE_UNREADABLE')


def display_frames(session, now):
    """Recent UI frames, anonymous within a bundle; never serialize raw attempt keys."""
    from app.raiju_throughput import points, WINDOW, STEP, MULTIPART_WINDOW
    from app.raiju_multipart import COUNTERS, DECISIONS
    from app.main import utc_timestamp
    limit = 1000
    samples = session.execute(select(points.c.observed_at, points.c.mbps,
        func.substr(points.c.rates, 1, 65537)).order_by(
            points.c.observed_at.desc()).limit(limit + 1)).all()
    result, aliases = [], {}
    invalid = 0
    for i, (at, total, raw) in enumerate(samples[:limit]):
        at = utc_timestamp(at)
        gap = (at - utc_timestamp(samples[i+1][0])).total_seconds() if i+1 < len(samples) else None
        frame = dict(observed_at=at, age_seconds=round((now-at).total_seconds(), 3),
                     interval_seconds=gap, valid=False)
        result.append(frame)
        try:
            rates = json.loads(raw) if len(raw) <= 65536 else None
            parts = {}
            context = {}
            if isinstance(rates, dict):
                context = rates.pop('_context', {})
                if not isinstance(context, dict) or any(
                        key not in rates or not isinstance(info, dict)
                        or set(info) != {'wave_id','source_id','size_bytes','accepted_bytes','window_bytes','idle_ms'}
                        or any(type(value) is not int or value < 0 for value in info.values())
                        for key, info in context.items()):
                    raise ValueError
                parts = rates.pop('_parts', {})
                if not isinstance(parts, dict) or any(
                        key not in rates or not isinstance(gauge, dict)
                        or set(gauge) != {'active', 'part_bytes', 'inflight_bytes'}
                        or any(type(value) is not int or value < 0 for value in gauge.values())
                        for key, gauge in parts.items()):
                    raise ValueError
                window = rates.pop("_window", WINDOW)
                if type(window) is not int or not WINDOW <= window <= MULTIPART_WINDOW:
                    raise ValueError
                frame["window_seconds"] = window
                if "_multipart" in rates:
                    lane = rates.pop("_multipart")
                    if (not isinstance(lane, dict) or lane.get("decision") not in DECISIONS
                            or any(k not in COUNTERS or type(v) not in (int, float)
                                   or not math.isfinite(v) or v < 0
                                   for k, v in lane.items() if k != "decision")):
                        raise ValueError
                    frame["multipart"] = lane
            if isinstance(rates, dict) and "_health" in rates:
                health = rates.pop("_health")
                if not isinstance(health, dict) or any(
                        k not in ("blocked", "stalled", "ownership") or type(v) is not int or v < 0
                        for k, v in health.items()):
                    raise ValueError
                frame["health"] = health
            if (not isinstance(rates, dict) or len(rates)>128 or
                    not all(re.fullmatch(r'[0-9]+:[0-9]+', key) for key in rates) or
                    not all(type(r) in (int, float) and math.isfinite(r) and r>=0
                            for r in (total, *rates.values()))):
                raise ValueError
        except (ValueError, TypeError, OverflowError, RecursionError):
            invalid += 1
            continue
        workers = [{'attempt': aliases.setdefault(key, len(aliases)+1), 'mbps': value,
                    **context.get(key, {}),
                    **({'multipart': parts[key]} if key in parts else {})}
                   for key,value in rates.items()]
        active = round(sum(rates.values()), 2)
        delta = round(total-active, 2)
        # Only an estimate: active rates and total are rounded independently.
        tolerance = (len(workers)+1)*0.005
        frame.update(valid=True, aggregate_mbps=total, workers=workers, active_workers=len(workers),
            active_mbps=active, difference_mbps=delta,
            finished_estimate_mbps=max(0,delta) if delta>tolerance else 0,
            active_exceeds_total=delta < -tolerance)
    return dict(available=True, captured_at=now, window_seconds=WINDOW, cadence_seconds=STEP,
                coverage=dict(returned=len(result), limit=limit, more=len(samples)>limit, invalid=invalid),
                rows=result)


def scheduling_samples(session, now):
    """One indexed example per queue state per live wave, not an eligibility proof."""
    from app import main as m
    wave, item = m.Wave.__table__, m.TransferQueueItem.__table__
    states = ('READY', 'LEASED', 'RETRY_WAIT', 'MULTIPART_RESUME', 'AVAILABLE', 'EXPIRED',
              'REAPPROVAL_REQUIRED', 'FAILED')
    probes = [select(item.c.id).where(item.c.wave_id == wave.c.id, item.c.state == state)
              .order_by(item.c.id).limit(1).correlate(wave).scalar_subquery().label(state)
              for state in states]
    waves = session.execute(select(wave.c.id, wave.c.source_id, wave.c.status, *probes)
        .where(wave.c.status.not_in(('COMPLETED', 'SUPERSEDED', 'CANCELLED')))
        .order_by(wave.c.id.desc()).limit(201)).mappings().all()
    ids = [w[state] for w in waves[:200] for state in states if w[state] is not None]
    settings = session.get(m.RuntimeSettings, 1)
    samples = {}
    for row in session.execute(select(item.c.id, item.c.wave_id, item.c.state, item.c.retry_at,
            item.c.last_dispatched_at, item.c.restore_expires_at, item.c.predicted_transfer_seconds,
            item.c.priority_band, item.c.lease_expires_at).where(item.c.id.in_(ids))).mappings():
        point = dict(row, slack_seconds=None)
        prediction = row['predicted_transfer_seconds']
        if settings and row['restore_expires_at'] and prediction and prediction > 0 and math.isfinite(prediction):
            point['slack_seconds'] = m.transfer_priority(row['restore_expires_at'], prediction,
                                                        settings, now)[3]['slack_seconds']
        samples.setdefault(row['wave_id'], []).append(point)
    return dict(available=True, observed_at=now, scope='FIRST_ITEM_PER_STATE_NOT_RANKED',
                more=len(waves)>200, rows=[dict(wave_id=w['id'], source_id=w['source_id'],
                status=w['status'], examples=samples.get(w['id'], [])) for w in waves[:200]])


def restore_risk_history(session):
    from app.restore_risk_display import previous
    state = previous(session.connection())
    return dict(available=True, has_observations=bool(state.get('latest')), scope='ASYNC_DISPLAY', safety_seconds=3600,
                recovery_seconds=120, additional_margin_seconds=900,
                latest=state.get('latest'), history=state.get('history', [])[-64:])


def express_slots(session):
    """Export bounded, structured evidence only, never raw event text."""
    from app.express_admission_trace import clean as admission_fields
    from app.main import Event
    records = session.execute(select(Event.id, Event.created_at, Event.source_id, Event.wave_id,
        func.substr(Event.message, 1, 2048).label('payload')).where(
            Event.kind == 'P0_SLOT_DECISION').order_by(Event.id.desc()).limit(2001)).mappings().all()
    rows = []
    for record in records[:2000]:
        row = dict(record)
        try:
            data = json.loads(row.pop('payload'))
        except (ValueError, TypeError, RecursionError):
            continue
        if not isinstance(data, dict):
            continue
        reason = data.get('reason')
        if not isinstance(reason, str) or not re.fullmatch('[A-Z][A-Z0-9_]{0,47}', reason):
            continue
        for key in ('item_id', 'slot', 'target', 'owner'):
            if type(data.get(key)) is int and data[key] > 0:
                row[key] = data[key]
        free = data.get('free')
        if isinstance(free, list):
            row['free'] = [n for n in free[:64] if type(n) is int and n > 0]
        rows.append(dict(row, reason=reason, recheck=data.get('recheck') is True,
                         refresh=data.get('refresh') is True, **admission_fields(data)))
    return dict(rows=rows, more=len(records) > 2000)


def admission_timeline(production):
    """Reuse the same sanitized rows; never query a second, different instant."""
    slots = production.get('slot_decisions')
    if not slots:
        return dict(available=False, rows=[])
    rows = sorted(slots['rows'], key=lambda row: (row['created_at'], row['id']))
    from collections import Counter
    metrics = dict(decisions=len(rows), by_reason=dict(Counter(row['reason'] for row in rows)),
                   refresh_requests=sum(bool(row.get('refresh')) for row in rows),
                   rechecks=sum(bool(row.get('recheck')) for row in rows),
                   publications=len({row['version'] for row in rows if row.get('version')}))
    return dict(available=True, truncated=slots['more'], order='created_at,id', rows=rows, metrics=metrics)


def express_production(session):
    """Bounded P0 decisions only. Never export scope hashes, keys or provider text."""
    from app import express_decisions, express_import as p, main as m
    a, s, d = p.approvals.c, p.monitor.c, express_decisions.history.c
    wave, event = m.Wave, m.Event

    def code(value):
        return value if isinstance(value, str) and re.fullmatch('[A-Z][A-Z0-9_]{0,47}', value) else None

    query = (select(a.run_id, a.source_id, a.configuration_id, a.revision,
                    a.created_at, a.revoked_at, a.hold_reason, s.observed_at, s.payload)
             .select_from(p.approvals).outerjoin(p.monitor, (s.run_id == a.run_id)
                 & (s.source_id == a.source_id) & (s.configuration_id == a.configuration_id)
                 & (s.revision == a.revision))
             .order_by(s.observed_at.desc().nulls_last(), a.run_id.desc()).limit(101))
    runs = []
    for row in session.execute(query).mappings():
        entry = dict(row)
        payload = json.loads(entry.pop('payload') or '{}')
        entry['hold_reason'] = code(entry['hold_reason'])
        for field in ('capacity_reason', 'run_state', 'active_state', 'dispatch'):
            entry[field] = code(payload.get(field))
        for field in ('total', 'total_bytes', 'remaining_waves', 'confirmed', 'confirmed_bytes',
                      'active_wave', 'capacity_bytes', 'mbps', 'slack_seconds'):
            value = payload.get(field)
            if type(value) in (int, float) and math.isfinite(value):
                entry[field] = value
        entry['catching_up'] = payload.get('catching_up') is True
        for key in ('dispatch_probe_at', 'dispatched_at'):
            if isinstance(payload.get(key), str) and re.fullmatch(r'[0-9T:+.Z-]{10,40}', payload[key]):
                entry[key] = payload[key]
        runs.append(entry)

    kinds = ('P0_WAVE_MATERIALIZED', 'P0_WAVE_DELIVERED', 'P0_RESTORE_CHECK_PENDING',
             'DYNAMIC_RESTORE_DEFERRED', 'DYNAMIC_RESTORE_RELEASED', 'STANDARD_TRANSFER_PREPARATION',
             'DYNAMIC_RESTORE_DEADLINE_MISSED', 'P0_STANDARD_REVALIDATED')
    events = session.execute(select(event.id, event.wave_id, wave.pipeline_run_id,
        event.kind, event.created_at).join(wave, wave.id == event.wave_id)
        .where(event.kind.in_(kinds), wave.planner_mode == 'P0_IMPORT')
        .order_by(event.id.desc()).limit(251)).mappings().all()
    dispatch = session.execute(select(d.id, d.wave_id, d.queue_item_id, d.reason, d.observed_at)
        .select_from(express_decisions.history).join(wave, wave.id == d.wave_id)
        .where(wave.planner_mode == 'P0_IMPORT').order_by(d.id.desc()).limit(251)).mappings().all()
    return dict(available=True, runs=runs[:100], events=[dict(row) for row in events[:250]],
                slot_decisions=express_slots(session),
                dispatch=[dict(row, reason=code(row.reason)) for row in dispatch[:250]],
                more=dict(runs=len(runs)>100, events=len(events)>250, dispatch=len(dispatch)>250))


def express_plans(session):
    """Only structured planner metrics; never forward raw audit messages."""
    from app.main import Event
    limit = 2000
    history = session.execute(select(Event.id, Event.source_id, Event.wave_id, Event.created_at,
        func.substr(Event.message, 1, 4096)).where(Event.kind == 'P0_PLAN_DECISION')
        .order_by(Event.id.desc()).limit(limit+1)).all()
    numeric = set("""run_id configuration_id revision snapshot_version candidates file_limit byte_limit
        initial_seconds historical_files conservative_mbps healthy_samples window_count excluded_bytes
        minimum_slack_seconds margin_seconds pending_restore_bytes
        deadline_seconds last_prediction_seconds last_profile_samples last_cost_seconds last_bytes
        attempted_seconds before_admission_files before_admission_bytes before_admission_seconds
        accepted_margin_seconds rejected_files rejected_bytes rejected_margin_seconds
        discovery_job_id discovery_pages selected_files selected_bytes selected_seconds""".split())
    decisions = []
    invalid = 0
    for identity, source, wave, at, raw in history[:limit]:
        try:
            data = json.loads(raw)
        except (TypeError, ValueError, RecursionError):
            data = None
        if not isinstance(data, dict) or not re.fullmatch('[A-Z][A-Z0-9_]{0,63}', str(data.get('result'))):
            invalid += 1
            continue
        record = dict(event_id=identity, source_id=source, wave_id=wave, at=at)
        for key, value in data.items():
            if key in numeric and type(value) in (int, float) and -1e30 < value < 1e30:
                record[key] = value
            if key in ('result', 'stop', 'last_tier', 'rejection', 'discovery_state') and isinstance(value, str) and re.fullmatch(
                    '[A-Z][A-Z0-9_]{0,63}', value):
                record[key] = value
        decisions.append(record)
    return dict(available=True, decisions=decisions, coverage=dict(limit=limit, more=len(history)>limit,
                invalid=invalid, returned=len(decisions), mode='MATERIALIZATION_AND_HOLD_TRANSITIONS'))


def express_active_items(session):
    from app import main as m, express_import as p
    from app.transfer_retry_report import details_dict, RESUME_REASONS
    obj, q = m.ObjectRecord, m.TransferQueueItem
    owner = session.execute(select(p.active).where(p.active.c.slot == 1)).mappings().first()
    result = dict(available=True, collected_at=m.utcnow(), items=[], more=False, limit=p.MAX_FILES)
    if not owner:
        return result
    result.update(run_id=owner.run_id, wave_id=owner.wave_id)
    from app.express_import_authority import persistent_standard
    run = session.get(m.DynamicPipelineRun, owner.run_id)
    persistent = bool(run and persistent_standard(session, run.source, run.id))
    b = p.members.c
    query = select(obj.id.label('object_id'), obj.storage_class, obj.size_bytes,
        b.available_at.label('authorization_start'), b.expires_at.label('authorization_end'),
        obj.state.label('object_state'), obj.planned_transfer_seconds, obj.transfer_progress_bytes,
        obj.transfer_started_at, obj.transfer_progress_at, obj.transfer_elapsed_seconds,
        obj.multipart_part_size, obj.multipart_updated_at, q.dispatch_batch_id,
        obj.delivery_integrity_status, obj.delivery_integrity_verified_at,
        q.id.label('queue_item_id'), q.state.label('queue_state'), q.priority_band, q.priority_score,
        q.available_at, q.restore_expires_at, q.retry_at, q.attempts, q.lease_expires_at,
        q.last_dispatched_at, q.transferred_at, q.updated_at,
        func.substr(q.priority_details_json, 1, CELL_LIMIT).label('details')).select_from(obj).outerjoin(
            p.members, (b.run_id == owner.run_id) & (b.object_id == obj.id)).outerjoin(q,
            (q.wave_id == obj.wave_id) & (q.object_id == obj.id)).where(obj.wave_id == owner.wave_id
        ).order_by(obj.id).limit(p.MAX_FILES+1)
    for row in session.execute(query).mappings():
        if len(result['items']) == p.MAX_FILES:
            result['more'] = True
            break
        item = dict(row)
        end = item['authorization_end']
        item['authorization_status'] = 'UNBOUND'
        if item['authorization_start'] and end:
            item['authorization_status'] = 'VALID' if m.utc_timestamp(end) > result['collected_at'] else 'EXPIRED'
        elif item['authorization_start'] and persistent and item['storage_class'] == 'STANDARD':
            item['authorization_status'] = 'PERSISTENT'
        reason = details_dict(item.pop('details')).get('resume_reason')
        if item['queue_state'] == 'MULTIPART_RESUME' and isinstance(reason, str) and reason in RESUME_REASONS:
            item['resume_reason'] = reason
        result['items'].append(item)
    return result


def active_leases(session):
    from app.main import TransferQueueItem
    queue = TransferQueueItem.__table__
    return rows(session, queue,
        ('id', 'source_id', 'wave_id', 'object_id', 'size_bytes', 'state', 'attempts',
         'lease_expires_at', 'last_dispatched_at', 'restore_expires_at', 'priority_band',
         'priority_score', 'predicted_transfer_seconds', 'preemption_count', 'updated_at', 'dispatch_batch_id'),
        predicate=queue.c.state == 'LEASED', order=[queue.c.id], limit=1000)


def discovery_timings(session):
    from app.main import Event
    fields = ('job_id', 'attempt', 'page', 'objects', 'selected', 'client_builds',
              'client_ms', 'list_ms', 'precommit_ms', 'lock_retries')
    result = []
    records = session.execute(select(Event.source_id, Event.created_at, Event.message)
        .where(Event.kind == 'P0_DISCOVERY_TIMING').order_by(Event.id.desc()).limit(5001)).all()
    for source_id, at, message in records[:5000]:
        try:
            data = json.loads(message)
        except (TypeError, ValueError):
            continue
        if isinstance(data, dict):
            result.append(dict(source_id=source_id, at=at.isoformat(), **{
                k: data[k] for k in fields if type(data.get(k)) is int}))
    return dict(available=True, truncated=len(records)>5000, rows=result)


def operational_snapshots(session, capture):
    from app import main, executive_exports, executive_export_policy, import_missing_reports, import_discovery
    from app import backup_config
    from app import executive_report_store as reports
    from app import restore_submission_state as restore_preparation
    entries = {}
    def add(name, table, fields, **options):
        entries[name] = capture.get(name, lambda: rows(session, table, fields, **options))
    # Active leases can be older than the latest 1,000 queue inserts.
    entries['transfer-active-leases.json'] = capture.get('transfer-active-leases.json', lambda: active_leases(session))
    lane = main.RuntimeLaneMeasurement.__table__
    from app import diagnostic_capacity
    entries['express-capacity.json'] = capture.get('express-capacity.json',
        lambda: diagnostic_capacity.capacity(session))
    entries['raiju-limits.json'] = capture.get('raiju-limits.json', diagnostic_capacity.limits, database=False)
    add('raiju-controller.json', main.RuntimeLaneControlState.__table__,
        ('id', 'host_worker_cap', 'approved_workers', 'target_workers', 'active_workers',
         'effective_worker_cap', 'observed_lane_mbps', 'observed_at', 'sample_at',
         'baseline_mbps', 'baseline_noise_mbps', 'decision_ceiling_mbps', 'experiment_target',
         'experiment_started_at', 'cooldown_until', 'growth_blocked', 'marginal_gain_mbps',
         'capacity_reason', 'decision_reason', 'updated_at'), limit=1)
    add('raiju-batches.json', main.TransferDispatchBatch.__table__,
        ('id','source_id','wave_id','task_id','priority_band','priority_score','object_limit',
         'byte_limit','object_count','bytes_planned','worker_target','active_workers',
         'effective_worker_cap','observed_lane_mbps','observed_per_raiju_mbps','observed_at',
         'host_capacity_factor','host_capacity_reason','marginal_gain_mbps','autoscale_reason',
         'state','reason','preempted_batch_id','started_at','completed_at'), limit=1000)
    entries['express-production.json'] = capture.get('express-production.json',
        lambda: express_production(session))
    entries['express-admission-timeline.json'] = capture.get('express-admission-timeline.json',
        lambda: admission_timeline(entries['express-production.json']), database=False)
    entries['express-planning.json'] = capture.get('express-planning.json', lambda: express_plans(session))
    entries['express-active-items.json'] = capture.get('express-active-items.json', lambda: express_active_items(session))
    from app import express_discovery
    entries['express-discovery-timing.json'] = capture.get('express-discovery-timing.json',
        lambda: discovery_timings(session))
    entries['express-discovery.json'] = capture.get('express-discovery.json',
        lambda: dict(available=True, runs=express_discovery.summaries(session)))
    entries['restore-risk-decisions.json'] = capture.get('restore-risk-decisions.json',
        lambda: restore_risk_history(session))
    entries['raiju-wave-samples.json'] = capture.get('raiju-wave-samples.json',
        lambda: scheduling_samples(session, main.utcnow()))
    add('raiju-dispatches.json', main.TransferLaneSegment.__table__,
        ('id', 'source_id', 'wave_id', 'queue_item_id', 'worker_slot', 'started_at',
         'completed_at', 'bytes_transferred', 'nearest_expiry_at', 'entry_reason', 'exit_reason'), limit=1000)
    add('raiju-scheduling.json', main.TransferLaneDecision.__table__,
        ('id', 'created_at', 'source_id', 'queue_item_id', 'priority_score', 'reason', 'candidates_json'),
        limit=250)
    add('runtime-lane-measurements.json', lane, ('id', 'observed_at', 'aggregate_mbps', 'active_workers'),
        order=[lane.c.observed_at.desc(), lane.c.id.desc()], limit=1000)
    entries['raiju-display-samples.json'] = capture.get('raiju-display-samples.json',
        lambda: display_frames(session, main.utcnow()))
    # Configuration is diagnostic metadata only; omit tenancy, bucket,
    # namespace and object names from bundles. No payloads or credentials.
    add('postgres-backup-configuration.json', backup_config.configuration,
        ('id', 'revision', 'automatic_enabled', 'cron', 'timezone', 'next_due_at',
         'manual_requested_at', 'updated_at'), limit=1)
    add('postgres-backup-executions.json', backup_config.executions,
        ('id', 'kind', 'state', 'configuration_revision', 'scheduled_for', 'started_at',
         'finished_at', 'size_bytes', 'error_code', 'provider_code', 'provider_status', 'provider_request_id'),
        order=[backup_config.executions.c.started_at.desc(), backup_config.executions.c.id.desc()], limit=100)
    add('executive-csv-policy.json', executive_export_policy.settings,
        ('id','minimum_age_minutes','automatic_summaries','updated_at'), limit=1)
    add('executive-report-configurations.json',reports.configs,(
        'id','revision','enabled','cron','timezone','current_job_id','next_due_at','last_scheduled_at',
        'updated_at','file_size','file_rows','file_sequence','file_revision','file_generated_at','file_data_as_of','last_success_at'),limit=16)
    add('executive-report-jobs.json',reports.jobs,(
        'id','configuration_id','revision','sequence','cause','state','project_cursor','projects_done','projects_total',
        'size_bytes','rows','data_as_of','attempts','available_at','created_at','updated_at','deadline_at',
        'operation_id','process_id','error_code','http_status','request_id'),
        order=[reports.jobs.c.created_at.desc(),reports.jobs.c.id.desc()],limit=512)
    add('executive-report-projects.json',reports.projects,('configuration_id','project_id'),
        order=[reports.projects.c.configuration_id,reports.projects.c.project_id],limit=8000)
    # Deliberately omit context_json: it freezes AWS request configuration and
    # idempotency identities, not useful public diagnostic payload.
    add('restore-preparations.json', restore_preparation.preparations,
        ('task_id','wave_id','protocol','progress_json','updated_at'),
        order=[restore_preparation.preparations.c.task_id.desc()], limit=100)
    add('restore-attempts.json', main.RestoreAttempt.__table__, (
        'id','wave_id','aws_region','job_id','job_status','expected_objects','succeeded_objects',
        'failed_objects','failure_summary','batch_describe_requests','completion_report_list_requests',
        'completion_report_get_requests','created_at','completed_at'))
    add('wave-configurations.json', main.WaveCreationConfiguration.__table__, (
        'id','source_id','mode','pipeline_run_id','size_unit','revision','legacy','activated_at','created_at','updated_at'))
    add('pipeline-runs.json', main.DynamicPipelineRun.__table__, (
        'id','source_id','status','planner_version','target_max_bytes','max_objects',
        'restore_days','restore_tier','transfer_strategy','selection_storage_class','discovery_generation','next_sequence',
        'queue_position','restore_validation_wave_id','created_at','completed_at','generation_completed_at'))
    add('import-missing-receipts.json', import_missing_reports.reports, (
        'id','source_id','mode','storage_class','csv_size_bytes','missing_count','accepted_count',
        'accepted_bytes','created_at','expires_at','delivered_at','confirmed_at','cancelled_at',
        'consumed_at','configuration_id'),
        order=[import_missing_reports.reports.c.created_at.desc(),import_missing_reports.reports.c.id.desc()])
    add('import-discovery-drafts.json', import_discovery.drafts, (
        'id','source_id','job_id','state','total','completed','found','created_at','expires_at'),
        order=[import_discovery.drafts.c.created_at.desc(),import_discovery.drafts.c.id.desc()])
    job_fields = ('id','project_id','state','requested_at','updated_at','available_at',
                  'expires_at','attempts','error_code','artifact_id')
    add('executive-csv-jobs.json', executive_exports.jobs, job_fields,
        order=[executive_exports.jobs.c.requested_at.desc(), executive_exports.jobs.c.id.desc()])
    add('executive-csv-pending.json', executive_exports.jobs, job_fields,
        predicate=executive_exports.jobs.c.state.in_(executive_exports.ACTIVE),
        order=[executive_exports.jobs.c.available_at, executive_exports.jobs.c.id])
    add('executive-csv-artifacts.json', executive_exports.artifacts, (
        'id','project_id','generation','data_version','computed_at','created_at','expires_at','rows','size_bytes','sha256'),
        order=[executive_exports.artifacts.c.created_at.desc(), executive_exports.artifacts.c.id.desc()])
    # Old running work must not disappear behind the latest 1,000 successes.
    task = main.Task.__table__
    add('tasks-pending.json', task, ('id','wave_id','kind','state','attempts','failure_count',
        'worker_id','error','available_at','lease_expires_at','created_at'),
        predicate=task.c.state.in_(('READY','RUNNING')), order=[task.c.available_at, task.c.id])
    return entries
