"""Bounded, advisory P0 progress. Never used to authorize a transfer."""
from datetime import timedelta
import json
import re
from math import ceil

from sqlalchemy import case, func, or_, select, text
from sqlalchemy.orm import Session, load_only

from app import express_import as p, express_import_sequence as sequence, restore_slack


def _issue(provider, evidence, at, message=None, severity='danger'):
    from app.wave_health import safe_message
    def identifier(key, pattern):
        value = evidence.get(key)
        if isinstance(value, str) and re.fullmatch(pattern, value) and safe_message(value) == value:
            return value
    clean = safe_message(message)
    status = evidence.get('http_status')
    return dict(provider=provider, severity=severity,
                at=restore_slack.timestamp(at).isoformat() if at else None,
                operation=identifier('operation', r'[a-zA-Z][a-zA-Z0-9_.-]{0,79}'),
                code=identifier('error_code', r'[a-zA-Z][a-zA-Z0-9_.-]{0,79}'),
                request_id=identifier('request_id', r'[A-Za-z0-9/_.:+-]{1,256}'),
                http_status=status if type(status) is int and 100 <= status <= 599 else None,
                message=clean[:600] if clean else None,
                limited=bool(message and (not clean or len(clean) > 600 or '[REDACTED' in clean)))


def operational_issues(db, wave_id):
    """Use live blockers and failed rows only; a successful retry clears the alert."""
    from app import main as m, wave_health
    health = wave_health.collect(db)
    current = health['waves'].get(wave_id, {})
    issues = []
    if 'incident' in current:
        block = health['incidents'][current['incident']]
        issues.append(_issue('AWS', block, block['last_failure_at'], block['message']))
    elif current.get('task'):
        detail = current.get('detail')
        issues.append(_issue('AWS' if detail else 'Raijin', {'operation': current['task']},
                             None, detail, current['severity']))
    q = m.TransferQueueItem
    failed = db.execute(select(q.state, q.updated_at, func.substr(q.priority_details_json, 1, 16384))
        .where(q.wave_id == wave_id, q.state.in_(['FAILED', 'REAPPROVAL_REQUIRED', 'EXPIRED']))
        .order_by(q.id.desc()).limit(p.MAX_FILES).execution_options(yield_per=32))
    providers = set()
    for state, at, raw in failed:
        try:
            error = json.loads(raw or '{}').get('last_transfer_error') or {}
        except (ValueError, AttributeError, RecursionError):
            error = {}
        if not isinstance(error, dict):
            error = {}
        provider = next((name for name in ('aws', 'oci') if isinstance(error.get(name), dict)), None)
        if provider in providers:
            continue
        providers.add(provider)
        details = error[provider] if provider else {'operation': state}
        try:
            detected = restore_slack.timestamp(error.get('at')) or at
        except (TypeError, ValueError, OSError, OverflowError):
            detected = at
        issues.append(_issue(provider.upper() if provider else 'Raijin', details, detected,
                             details.get('provider_message') if provider == 'aws' else None))
        if len(providers) == 3:
            break
    return issues


def _receipts(db, source, run, wave, now):
    from app import main as m
    from app.express_import_authority import persistent_standard
    persistent = persistent_standard(db, source, run.id)
    obj, q, item = m.ObjectRecord, m.TransferQueueItem, m.ImportPipelineItem
    query = (select(obj, q, p.members.c.identity, p.members.c.available_at, p.members.c.expires_at).select_from(item)
             .join(obj, obj.id == item.object_id)
             .join(p.members, (p.members.c.object_id == obj.id) & (p.members.c.run_id == run.id))
             .outerjoin(q, (q.object_id == obj.id) & (q.wave_id == wave.id))
             .where(item.pipeline_run_id == run.id, item.wave_id == wave.id, obj.wave_id == wave.id)
             .options(load_only(obj.source_id, obj.is_current_revision, obj.object_key, obj.version_id,
                                obj.etag, obj.size_bytes, obj.storage_class, obj.destination_object_key,
                                obj.state, obj.transferred_at, obj.transfer_progress_bytes,
                                obj.delivery_integrity_status, obj.delivery_integrity_verified_at,
                                obj.delivery_integrity_algorithm, obj.delivery_integrity_checksum),
                      load_only(q.source_id, q.state, q.transferred_at, q.size_bytes))
             .limit(p.MAX_FILES + 1).execution_options(yield_per=250))
    result = dict(files=0, volume=0, confirmed=0, confirmed_bytes=0, ready=0, failures=0)
    for record, row, fingerprint, start, end in db.execute(query):
        result['files'] += 1
        result['volume'] += record.size_bytes
        if sequence.valid_receipt(source, record, row, fingerprint):
            result['confirmed'] += 1
            result['confirmed_bytes'] += record.size_bytes
            stamp = m.utc_timestamp(row.transferred_at).isoformat()
            result['last_delivery'] = max(result.get('last_delivery', ''), stamp)
        elif row and row.state in ('READY', 'LEASED', 'MULTIPART_RESUME'):
            result['ready'] += 1
            if row.state == 'LEASED':
                result['leased'] = True
            if 'authorization' not in result or row.state == 'LEASED':
                status = 'UNBOUND'
                if start and end:
                    status = 'VALID' if m.utc_timestamp(end) > now else 'EXPIRED'
                elif start and persistent and record.storage_class == 'STANDARD':
                    status = 'PERSISTENT'
                result['authorization'] = dict(object_id=record.id, status=status,
                    expires_at=m.utc_timestamp(end).isoformat() if end else None)
        elif row and row.state in ('FAILED', 'REAPPROVAL_REQUIRED', 'EXPIRED'):
            result['failures'] += 1
    return result


def _capacity(db, run, now):
    from app import express_priority, main as m
    point = express_priority.published(db, claim=False)
    budget = (point or {}).get('payload')
    reason = restore_slack.simulate(budget, 0, now)
    result = dict(capacity_reason=reason, capacity_bytes=None, valid_until=None)
    if reason != 'WOULD_FIT':
        return result
    settings = db.get(m.RuntimeSettings, 1)
    if not settings or express_priority.risk_pending(db, settings, now):
        return dict(result, capacity_reason='RESTORE_RISK')
    if restore_slack.bandwidth_limit_changed(budget, settings.max_throughput_mbps):
        return dict(result, capacity_reason='BANDWIDTH_LIMIT_CHANGED')
    rate = budget['conservative_mbps']
    slack = restore_slack.remaining_file_slack(budget, 0, now)
    seconds = min(run.target_transfer_seconds, run.restore_days * 21600)
    item = m.ImportPipelineItem
    next_class = db.scalar(select(m.ObjectRecord.storage_class).select_from(item)
        .join(m.ObjectRecord, m.ObjectRecord.id == item.object_id)
        .where(item.pipeline_run_id == run.id, item.wave_id.is_(None))
        .order_by(item.sequence).limit(1))
    from app.express_import_authority import persistent_standard
    if next_class not in ('GLACIER', 'DEEP_ARCHIVE') and not (
            next_class == 'STANDARD' and persistent_standard(db, run.source, run.id)):
        seconds = min(seconds, 3600)
    if slack is not None:
        seconds = min(seconds, max(0, ceil(slack) - 1))
    result.update(capacity_bytes=min(run.target_max_bytes, p.TB, int(seconds * rate * 125000)),
                  valid_until=restore_slack.timestamp(budget['valid_until']).isoformat(),
                  mbps=rate, slack_seconds=slack)
    return result


def measure(db, run, cfg, previous, now):
    from app import main as m, wave_configuration_totals as totals, express_decisions
    source = run.source
    progress = dict(previous.get('closed') or dict(last_id=0, files=0, volume=0, waves=0))
    slot = db.execute(select(p.active).where(p.active.c.slot == 1)).first()
    active_id = slot.wave_id if slot and slot.run_id == run.id else None
    # Catch up one historical wave per turn, independent of inventory size.
    waves = list(db.scalars(select(m.Wave).where(m.Wave.pipeline_run_id == run.id,
        m.Wave.source_id == source.id, m.Wave.planner_mode == 'P0_IMPORT',
        m.Wave.id > progress['last_id'], m.Wave.id != active_id)
        .order_by(m.Wave.id).limit(2)))
    catching_up = len(waves) > 1
    if waves:
        wave = waves[0]
        if sequence.delivered(db, source, run, wave):
            count, volume = db.execute(select(func.count(), func.sum(m.ObjectRecord.size_bytes))
                .where(m.ObjectRecord.wave_id == wave.id)).one()
            progress.update(last_id=wave.id, files=progress['files'] + count,
                            volume=progress['volume'] + int(volume), waves=progress['waves'] + 1)
        else:
            catching_up = True
    current = db.get(m.Wave, active_id) if active_id else None
    if current and (current.source_id != run.source_id or current.pipeline_run_id != run.id):
        raise ValueError('P0 owner mismatch')
    live = _receipts(db, source, run, current, now) if current else {}
    selected = totals.persisted_for_page([cfg])[cfg.id]
    count, volume = selected['objects'], selected['size_bytes']
    if run.status == 'COMPLETED' and not catching_up and not current and progress['waves']:
        count, volume = progress['files'], progress['volume']
    result = dict(closed=progress, catching_up=catching_up, active_wave=active_id,
                  active_state=current.status if current else None, active=live,
                  confirmed=progress['files'] + live.get('confirmed', 0),
                  confirmed_bytes=progress['volume'] + live.get('confirmed_bytes', 0),
                  total=count, total_bytes=volume, remaining_waves=None, eta=None,
                  waiting_for_slot=bool(slot and not current and not run.completed_at),
                  run_state=run.status, observed_at=now.isoformat())
    if count is not None and volume is not None and not catching_up:
        files = count - progress['files'] - live.get('files', 0)
        size = volume - progress['volume'] - live.get('volume', 0)
        if min(files, size) >= 0 and run.max_objects > 0 and run.target_max_bytes > 0:
            result['remaining_waves'] = max(ceil(files / min(run.max_objects, p.MAX_FILES)),
                                            ceil(size / min(run.target_max_bytes, p.TB))) + int(bool(current))
    if not run.completed_at:
        result.update(_capacity(db, run, now))
    if current:
        result['issues'] = operational_issues(db, active_id)
        decision = express_decisions.latest(db.connection(), [active_id]).get(active_id)
        if decision and now - timedelta(seconds=60) <= decision['observed_at'] <= now:
            result.update(dispatch=decision['reason'], dispatched_at=decision['observed_at'].isoformat())
            if decision['reason'] != 'RESERVED' and live['ready']:
                result['dispatch_wait'] = decision['reason']
        elif live['ready'] and not live.get('leased'):
            # Read-only probe on the monitor cadence, never a lease or a grant.
            from app import express_import_authority as auth
            holds = []
            item = auth.candidate(db, {source.id}, now, claim=False, holds=holds)
            result['dispatch'] = 'ELIGIBLE' if item else holds[0][2] if holds else 'NOT_ELIGIBLE'
            result['dispatch_probe_at'] = now.isoformat()
            if holds:
                result['dispatch_wait'] = holds[0][2]
        if (not result['issues'] and not result.get('dispatch_wait')
                and result['remaining_waves'] == 1 and result.get('mbps') and live['confirmed'] >= 5
                and live['ready'] and live['ready'] + live['confirmed'] == live['files']
                and current.status in ('TRANSFER_DRAINING', 'TRANSFERRING')
                and not current.transfer_clock_held and current.transfer_observed_started_at
                and now - timedelta(seconds=120) <= restore_slack.timestamp(live['last_delivery']) <= now):
            elapsed = (now - m.utc_timestamp(current.transfer_observed_started_at)).total_seconds()
            if elapsed >= 60 and live['confirmed_bytes'] > 0:
                speed = min(result['mbps'] * 125000, live['confirmed_bytes'] / elapsed)
                duration = max((live['volume'] - live['confirmed_bytes']) / speed,
                               live['ready'] * elapsed / live['confirmed'])
                if duration <= run.target_transfer_seconds:
                    result['eta'] = (now + timedelta(seconds=ceil(duration))).isoformat()
    return result


def advance(engine):
    from app import main as m, maintenance
    token = maintenance.admit(engine, 'express-monitor')
    if token is None:
        return
    try:
        with Session(engine) as db, db.begin():
            if engine.dialect.name == 'postgresql':
                db.execute(text('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ'))
                db.execute(text("SET LOCAL statement_timeout = '2500ms'"))
                if not db.scalar(text('SELECT pg_try_advisory_xact_lock(824196)')):
                    return
            now = m.utcnow()
            r, cfg, s = m.DynamicPipelineRun, m.WaveCreationConfiguration, p.monitor.c
            a = p.approvals.c
            row = db.execute(select(r, cfg, s.payload, s.revision, s.configuration_id, s.source_id)
                .select_from(r).join(cfg, cfg.pipeline_run_id == r.id)
                .join(p.approvals, (a.run_id == r.id) & (a.source_id == r.source_id)
                      & (a.configuration_id == cfg.id) & (a.revision == cfg.revision))
                .outerjoin(p.monitor, s.run_id == r.id)
                .where(r.planner_version == p.PLANNER, cfg.source_id == r.source_id,
                       or_(s.run_id.is_(None), s.revision != cfg.revision, s.configuration_id != cfg.id,
                           s.source_id != r.source_id, s.observed_at < r.completed_at,
                           (r.completed_at.is_(None) | s.payload.like('%"catching_up": true%'))
                           & (s.observed_at < now - timedelta(seconds=15))))
                .order_by(case((r.id == select(p.active.c.run_id).where(
                    p.active.c.slot == 1).scalar_subquery(), 0), else_=1),
                    s.observed_at.asc().nulls_first(), r.id.desc()).limit(1)).first()
            if not row:
                return
            run, config, raw, revision, config_id, source_id = row
            same = (revision, config_id, source_id) == (config.revision, config.id, run.source_id)
            previous = json.loads(raw) if raw and same else {}
            point = measure(db, run, config, previous, now)
            values = dict(configuration_id=config.id, source_id=run.source_id, revision=config.revision,
                          observed_at=now, payload=json.dumps(point, allow_nan=False, ensure_ascii=False))
            if raw is None:
                db.execute(p.monitor.insert().values(run_id=run.id, **values))
            else:
                db.execute(p.monitor.update().where(s.run_id == run.id).values(**values))
            return run.id
    finally:
        maintenance.finish(engine, token, 'express-monitor')
