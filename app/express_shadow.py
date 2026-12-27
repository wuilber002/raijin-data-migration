"""Read-only sampling of the persisted Express observer, not a dispatch probe."""
import argparse
from collections import Counter
from datetime import datetime
import json
from math import ceil, isfinite
import re
import sys
import time

from sqlalchemy import func, select, text
from sqlalchemy.exc import SQLAlchemyError

from app import console_read_models as models, restore_slack as slack
from app import express_grant_observation, express_multipart_shadow, raiju_multipart
from app.runtime_context import RAIJIN_BUILD_REVISION, boot_identity
from app.express_sample_contract import (
    DISPATCH_CHECKPOINT_GUARD_SECONDS, MAX_BATCH_PARTS,
    OCCUPANCY_UNCERTAINTY_REASONS, PENDING_UNCERTAINTY_REASONS, REFERENCE_FILE_BYTES,
    critical_wave_breakdown, first_file_limits_match, limiting_rate_inputs, observation_tag,
    prepared_observation_tag, protected_load, unique_fields,
)

def critical_window(budget, stamp, basis, expiry, checked_at, *, shortfall=False):
    """Keep a file's binding deadline distinct from an existing restore deficit."""
    windows = budget.get('windows')
    if not isinstance(windows, list) or not 0 < len(windows) <= 2 * slack.MAX_GROUPS:
        return None
    rate = budget.get('conservative_mbps')
    if type(rate) not in (int, float) or not isfinite(rate) or rate <= 0:
        return None
    candidates = []
    estimates = {}
    for window in windows:
        if not isinstance(window, dict):
            return None
        remaining = window.get('remaining_bytes')
        pending = window.get('pending_restore_bytes')
        cumulative = window.get('cumulative_bytes')
        seconds = window.get('slack_seconds')
        try:
            deadline = slack.timestamp(window.get('expires_at'))
        except (TypeError, ValueError, OverflowError):
            return None
        if (not deadline or any(type(v) is not int or v < 0 for v in (remaining, pending, cumulative))
                or pending > remaining or remaining > cumulative
                or type(seconds) not in (int, float) or not isfinite(seconds)):
            return None
        candidates.append((seconds, deadline, remaining, pending, cumulative))
        if pending and window.get('estimated_pending_expiry_at'):
            try:
                estimate = slack.timestamp(window['estimated_pending_expiry_at'])
                if estimate > deadline and not any((estimate.hour, estimate.minute, estimate.second, estimate.microsecond)):
                    estimates[deadline] = estimate.isoformat()
            except (TypeError, ValueError, OverflowError, OSError):
                pass  # An optional estimate cannot replace or invalidate a measured deadline.
    seconds, deadline, remaining, pending, cumulative = min(candidates)
    if (seconds > 0) != shortfall or seconds != budget.get('minimum_slack_seconds'):
        return None
    evidence = dict(checked_at=checked_at.isoformat(), published_at=stamp.isoformat(),
                sample_at=basis.isoformat() if basis else None, valid_until=expiry.isoformat(),
                window_expires_at=deadline.isoformat(), slack_seconds=seconds,
                window_bytes=remaining, window_pending_restore_bytes=pending,
                cumulative_bytes=cumulative, conservative_mbps=rate)
    if deadline in estimates:
        evidence['estimated_pending_expiry_at'] = estimates[deadline]
    uncertainty = budget.get('pending_uncertainty')
    if isinstance(uncertainty, str) and uncertainty in PENDING_UNCERTAINTY_REASONS:
        evidence['pending_uncertainty'] = uncertainty
    if (details := critical_wave_breakdown(budget.get('critical_wave_breakdown'), cumulative)) is not None:
        evidence['wave_breakdown'] = details
    if (inputs := limiting_rate_inputs(budget.get('rate_inputs'), rate)) is not None:
        evidence['rate_inputs'] = inputs
    busy = budget.get('occupancy')
    if isinstance(busy, dict):
        costs = dict(additional_occupied_bytes=busy.get('additional_bytes'),
                     margin_seconds=budget.get('margin_seconds'))
        if protected_load(costs, cumulative, rate, (deadline - stamp).total_seconds(), seconds):
            evidence['cost_inputs'] = costs
    if shortfall and 'cost_inputs' not in evidence:
        return None
    return evidence


def sample(engine, *, explain=False, candidate_bytes=None):
    from app.main import RuntimeSettings

    c, s = models.control.c, models.snapshots.c
    failure = models.snapshots.alias('budget_failure')
    f = failure.c
    with engine.connect() as conn, conn.begin():
        if conn.dialect.name == 'postgresql':
            conn.execute(text('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY'))
            conn.execute(text("SET LOCAL statement_timeout = '1500ms'"))
        point = conn.execute(select(s.computed_at, func.substr(s.payload_json, 1, 262145),
                                    RuntimeSettings.max_throughput_mbps, RuntimeSettings.multipart_part_size_mib,
                                    s.tenant_id, s.generation, f.version, s.version)
            .select_from(models.control.join(models.snapshots, c.tenant_id == s.tenant_id)
                         .outerjoin(failure, (f.tenant_id == s.tenant_id) & (f.generation == s.generation)
                                    & (f.scope_type == slack.FAILURE_SCOPE) & (f.scope_id == 0))
                         .outerjoin(RuntimeSettings.__table__, RuntimeSettings.id == 1))
            .where(c.id == 1, c.capture_enabled.is_(True), c.baseline_complete.is_(True),
                   c.state.not_in(('SUSPENDED', 'BUILDING')), c.consecutive_failures == 0,
                   s.generation == c.generation, s.contract_version == models.CONTRACT_VERSION,
                   s.version.between(0, c.version), s.scope_type == slack.SCOPE, s.scope_id == 0,
                   f.version.is_(None) | (f.version < s.version))).first()
        samples = slack.recent_samples(conn)
    result = dict(at=models.now(), latest=slack.timestamp(samples[0].observed_at) if samples else None)
    if not point:
        return dict(result, state='NO_CURRENT_POINT')
    stamp, raw, bandwidth_limit, part_mib, tenant, generation, last_failure, version = point
    if not raw or len(raw) > 262144:
        return dict(result, state='INVALID_POINT')
    budget = json.loads(raw)
    stamp = slack.timestamp(stamp)
    expiry = slack.timestamp(budget['valid_until'])
    if (budget['schema'] != 3 or budget['mode'] != 'OBSERVE'
            or stamp != slack.timestamp(budget['observed_at'])
            or not expiry or expiry > stamp + slack.TTL or stamp > result['at']):
        return dict(result, state='INVALID_POINT')
    basis = slack.timestamp(budget.get('sample_at'))
    published_basis = budget.get('sample_basis')
    matches_samples = len(samples) == slack.SAMPLES and published_basis == slack.sample_basis(samples)
    result.update(point=stamp, basis=basis)
    if explain:
        result['reason'] = budget['reason']
        if budget['reason'] == 'PENDING_RESTORE_UNCERTAIN':
            uncertainty = budget.get('pending_uncertainty')
            if isinstance(uncertainty, str) and uncertainty in PENDING_UNCERTAINTY_REASONS:
                result['pending_uncertainty'] = uncertainty
        if budget['reason'] == 'OCCUPANCY_UNCERTAIN':
            uncertainty = budget.get('occupancy_uncertainty')
            if isinstance(uncertainty, str) and uncertainty in OCCUPANCY_UNCERTAINTY_REASONS:
                result['occupancy_uncertainty'] = uncertainty
        if samples and basis:
            result['input_newer_than_point'] = result['latest'] > basis
            if basis < result['latest'] <= result['at']:
                # Private correlation only. The sample timestamp alone does
                # not establish when the input became visible to a reader.
                result['_budget_key'] = (tenant, generation, version, stamp, basis, expiry,
                                         samples[0].id, samples[0].aggregate_mbps)
            if published_basis:
                result['input_changed_without_newer_timestamp'] = (
                    result['latest'] == basis and not matches_samples)
        if result['at'] >= expiry:
            result['expired_by_seconds'] = (result['at'] - expiry).total_seconds()
        elif budget['reason'] == 'AT_RISK':
            result['critical_window'] = critical_window(budget, stamp, basis, expiry, result['at'])
            # Keep the veto even if the estimate is no longer comparable.
            if (matches_samples and basis and not slack.bandwidth_limit_changed(budget, bandwidth_limit)
                    and slack.valid_observation_lifetime(budget, published_at=stamp)
                    and slack.risk_window_valid(budget)):
                result['_restore_slack'] = budget['minimum_slack_seconds']
    if result['at'] >= expiry:
        return dict(result, state='EXPIRED')
    if budget['reason'] != 'OBSERVED':
        return dict(result, state='AT_RISK' if budget['reason'] == 'AT_RISK' else 'NO_ESTIMATE')
    if slack.bandwidth_limit_changed(budget, bandwidth_limit):
        if explain:
            result['reason'] = 'BANDWIDTH_LIMIT_CHANGED'
        return dict(result, state='NO_ESTIMATE')
    if not matches_samples:
        return dict(result, state='NEW_INPUT')
    if (not slack.valid_observation_lifetime(budget, published_at=stamp)
            or not slack.observed_window_valid(budget)
            or type(budget.get('healthy_samples')) is not int or budget['healthy_samples'] not in (0, 1, 2)):
        return dict(result, state='INVALID_POINT')
    result['valid_until'] = expiry
    if explain and basis and 'pending_uncertainty' not in budget:
        result['_restore_slack'] = budget['minimum_slack_seconds']
    stable = budget['healthy_samples'] == 2
    if stable:
        # No candidate, lease, or live work is examined. This exercises only
        # the published restore-slack calculation at the reference size.
        reference = slack.simulate(budget, REFERENCE_FILE_BYTES, result['at'])
        if reference not in ('WOULD_FIT', 'INSUFFICIENT_SLACK'):
            return dict(result, state='INVALID_POINT')
        if explain:
            # Private comparison inputs; never include these in the JSON report.
            result['_series'] = (tenant, generation, last_failure, bandwidth_limit)
            result['_sample_basis'] = published_basis
            result['reference_file_result'] = reference
            result['reference_file_margin_seconds'] = slack.remaining_file_slack(
                budget, REFERENCE_FILE_BYTES, result['at'])
            if candidate_bytes is not None:
                decision = slack.simulate(budget, candidate_bytes, result['at'])
                if decision not in ('WOULD_FIT', 'INSUFFICIENT_SLACK'):
                    return dict(at=result['at'], state='INVALID_POINT')
                result['candidate_file_result'] = decision
                result['candidate_file_margin_seconds'] = slack.remaining_file_slack(
                    budget, candidate_bytes, result['at'])
                if candidate_bytes > raiju_multipart.DIRECT_SHA_LIMIT:
                    result['candidate_parts'] = candidate_parts(budget, result['at'], candidate_bytes, part_mib)
                    if result['candidate_parts'] is not None:
                        result['configured_part_mib'] = part_mib
                    if result['candidate_parts']:
                        # The run needs one part to remain possible, not the entire batch.
                        width = raiju_multipart.effective_multipart_part_size(
                            candidate_bytes, part_mib * raiju_multipart.MIB)
                        result['part_issue_before'] = slack.checkpoint_deadline(
                            budget, min(candidate_bytes, width), expiry, DISPATCH_CHECKPOINT_GUARD_SECONDS)
            if 'INSUFFICIENT_SLACK' in (reference, result.get('candidate_file_result')):
                result['shortfall_window'] = critical_window(
                    budget, stamp, basis, expiry, result['at'], shortfall=True)
    return dict(result, state='STABLE' if stable else 'RECOVERING')


def candidate_parts(budget, at, size, part_mib):
    """Upper bound for a new STANDARD upload at a stable point, not a lease."""
    if type(part_mib) is not int or not 16 <= part_mib <= 512:
        return None
    part_size = raiju_multipart.effective_multipart_part_size(size, part_mib * raiju_multipart.MIB)
    comparison = express_multipart_shadow.compare(
        budget, at, observation_state='STABLE', storage_class='STANDARD',
        remaining_bytes=size, part_size=part_size, max_parts=MAX_BATCH_PARTS,
        checkpoint_guard_seconds=DISPATCH_CHECKPOINT_GUARD_SECONDS, other_reserved_bytes=0)
    if comparison.part_window_result not in ('PARTS_WOULD_FIT', 'NO_PART_FITS'):
        return None
    return comparison.part_count


def _continuous(previous, current, interval, *, file_key=None, multipart=False):
    """Require the old opportunity to cover the next publication, not just nearby polls."""
    if not 0 < (current['at'] - previous['at']).total_seconds() <= 2 * interval:
        return False
    for key in ('point', 'basis'):
        if previous.get(key) is not None and current.get(key) is not None and current[key] < previous[key]:
            return False
    # Polls can skip an entire recovery cycle between two stable endpoints.
    if previous.get('_series') != current.get('_series'):
        return False
    if not slack.compatible_sample_basis(previous.get('_sample_basis'), current.get('_sample_basis'),
                                         advanced=previous.get('basis') != current.get('basis')):
        return False
    transition = current.get('point') or current['at']
    if previous.get('valid_until') is not None and transition >= previous['valid_until']:
        return False
    if multipart and previous.get('part_issue_before') is not None and transition >= previous['part_issue_before']:
        return False
    if file_key:
        margin = previous.get(f'{file_key}_margin_seconds')
        if margin is not None and (transition - previous['at']).total_seconds() >= margin:
            return False
    return True


def ending_multipart_window(rows, interval):
    """Count consecutive polls fitting at least one part at the final setting."""
    last = rows[-1]
    parts = last.get('candidate_parts') if last['state'] == 'STABLE' else None
    mib = last.get('configured_part_mib') if parts is not None else None
    earliest = last
    measurements = set()
    polls = 0
    if parts and mib:
        for row in reversed(rows):
            if (row['state'] != 'STABLE' or not row.get('candidate_parts')
                    or row.get('configured_part_mib') != mib
                    or (polls and not _continuous(row, earliest, interval, multipart=True))):
                break
            polls += 1
            earliest = row
            if row.get('basis') is not None:
                measurements.add(row['basis'])
    return dict(parts=parts, configured_part_mib=mib, polls=polls,
                seconds=(last['at'] - earliest['at']).total_seconds(), distinct_measurements=len(measurements))


def file_fit(rows, key, size_bytes, interval):
    start, previous = None, None
    inputs, longest, distinct = set(), 0, 0
    for row in rows:
        at = row['at']
        if previous is not None and not _continuous(previous, row, interval, file_key=key):
            start = None
            inputs.clear()
        previous = row
        if row['state'] != 'STABLE' or row.get(f'{key}_result') != 'WOULD_FIT':
            start = None
            inputs.clear()
            continue
        start = at if start is None else start
        longest = max(longest, (at - start).total_seconds())
        if row.get('basis') is not None:
            inputs.add(row['basis'])
            distinct = max(distinct, len(inputs))
    worst = min((row for row in rows if row['state'] == 'STABLE'
                 and row.get(f'{key}_margin_seconds') is not None),
                key=lambda row: row[f'{key}_margin_seconds'], default=None)
    report = dict(size_bytes=size_bytes, stable_poll_results=dict(Counter(
        row[f'{key}_result'] for row in rows if row['state'] == 'STABLE' and f'{key}_result' in row)),
        longest_sampled_fit_run_seconds=longest, max_distinct_measurements_in_fit_run=distinct,
        worst_margin_seconds=worst[f'{key}_margin_seconds'] if worst else None)
    if worst and worst.get(f'{key}_result') == 'INSUFFICIENT_SLACK' and worst.get('shortfall_window'):
        report['shortfall_window'] = worst['shortfall_window']
    if key == 'candidate_file':
        report['ending_fit'] = dict(
            fits=start is not None,
            seconds=(rows[-1]['at'] - start).total_seconds() if start is not None else 0,
            distinct_measurements=len(inputs),
        )
    return report


def p95(values):
    return sorted(values)[ceil(.95 * len(values)) - 1] if values else None


def restore_slack_summary(rows):
    """Measure the reserve at poll time, before charging a hypothetical file."""
    measured = []
    no_deadline = 0
    for row in rows:
        if row['state'] not in ('STABLE', 'RECOVERING', 'AT_RISK') or '_restore_slack' not in row:
            continue
        if row['_restore_slack'] is None:
            no_deadline += 1
        else:
            age = (row['at'] - row['point']).total_seconds()
            measured.append((row['_restore_slack'] - age, row['at']))
    worst = min(measured, default=None)
    return dict(measured_polls=len(measured), no_deadline_polls=no_deadline,
                unavailable_polls=len(rows)-len(measured)-no_deadline,
                nonpositive_polls=sum(value <= 0 for value, _ in measured),
                minimum_seconds=worst[0] if worst else None,
                minimum_at=worst[1].isoformat() if worst else None)


def summarize(rows, *, explain=False, interval=5, candidate_bytes=None):
    # The first point predates our observation window. Count subsequent
    # distinct physical timestamps only once, even after republication.
    seen = set()
    delays, computation_delays, visibility_delays = [], [], []
    points = set()
    for row in rows:
        point = row.get('point')
        if point:
            points.add(point)
        basis = row.get('basis')
        if basis and point and basis not in seen and rows[0]['at'] < basis <= point <= row['at']:
            delays.append((row['at'] - basis).total_seconds())
            if explain:
                computation_delays.append((point - basis).total_seconds())
                visibility_delays.append((row['at'] - point).total_seconds())
            seen.add(basis)
    report = dict(start=rows[0]['at'].isoformat(), end=rows[-1]['at'].isoformat(),
                polls=len(rows), states=dict(Counter(row['state'] for row in rows)),
                distinct_points=len(points), observed_inputs=len(seen),
                first_seen_p95_s=p95(delays),
                latest_inputs_seen=len({r['latest'] for r in rows if r.get('latest')
                                        and r['latest'] > rows[0]['at']}),
                mode='OBSERVE_ONLY')
    if explain:
        risk = [row for row in rows if row['state'] == 'AT_RISK']
        windows = [row['critical_window'] for row in risk if row.get('critical_window')]
        expired = [row['expired_by_seconds'] for row in rows if 'expired_by_seconds' in row]
        stable_start = None
        longest_stable_run = 0
        stable_run_polls = 0
        previous = None
        missed_intervals = 0
        max_poll_gap = 0
        early_inputs = set()
        expired_with_early_input = 0
        for row in rows:
            key = row.get('_budget_key')
            if key and row.get('input_newer_than_point') and row['latest'] <= row['at']:
                if row['state'] == 'EXPIRED':
                    expired_with_early_input += (key, row['latest']) in early_inputs
                elif row['state'] != 'INVALID_POINT':
                    early_inputs.add((key, row['latest']))
            gap = (row['at'] - previous['at']).total_seconds() if previous is not None else None
            interrupted = gap is not None and not 0 < gap <= 2 * interval
            if gap is not None:
                max_poll_gap = max(max_poll_gap, gap)
                missed_intervals += int(interrupted)
            if row['state'] != 'STABLE' or (previous and not _continuous(previous, row, interval)):
                stable_start = None
                stable_run_polls = 0
            previous = row
            if row['state'] != 'STABLE':
                continue
            stable_start = row['at'] if stable_start is None else stable_start
            stable_run_polls += 1
            longest_stable_run = max(longest_stable_run, (row['at'] - stable_start).total_seconds())
        report['diagnostics'] = dict(
            restore_slack=restore_slack_summary(rows),
            first_seen_timing=dict(
                samples=len(delays), sample_to_computed_p95_s=p95(computation_delays),
                sample_to_computed_max_s=max(computation_delays, default=None),
                computed_to_first_read_p95_s=p95(visibility_delays),
                computed_to_first_read_max_s=max(visibility_delays, default=None)),
            reference_file=file_fit(rows, 'reference_file', REFERENCE_FILE_BYTES, interval),
            longest_sampled_stable_run_seconds=longest_stable_run,
            ending_stable_run_polls=stable_run_polls,
            interrupted_poll_gaps=missed_intervals,
            max_poll_gap_seconds=max_poll_gap,
            no_estimate_reasons=dict(Counter(row['reason'] for row in rows if row['state'] == 'NO_ESTIMATE')),
            pending_uncertainty_reasons=dict(Counter(row['pending_uncertainty'] for row in rows
                if row['state'] == 'NO_ESTIMATE' and 'pending_uncertainty' in row)),
            occupancy_uncertainty_reasons=dict(Counter(row['occupancy_uncertainty'] for row in rows
                if row['state'] in ('NO_ESTIMATE', 'EXPIRED') and 'occupancy_uncertainty' in row)),
            expired_reasons=dict(Counter(row['reason'] for row in rows if row['state'] == 'EXPIRED')),
            max_expired_by_seconds=max(expired, default=None),
            expired_with_newer_input_seen_before_expiry=expired_with_early_input,
            expired_with_newer_input=sum(row['state'] == 'EXPIRED' and row.get('input_newer_than_point', False)
                                         for row in rows),
            at_risk_with_newer_input=sum(row.get('input_newer_than_point', False) for row in risk),
            changed_inputs_without_newer_timestamp=dict(Counter(
                row['state'] for row in rows if row.get('input_changed_without_newer_timestamp'))),
            at_risk_without_valid_window=len(risk) - len(windows),
            worst_at_risk_window=min(windows, key=lambda window: window['slack_seconds'], default=None),
        )
        if candidate_bytes is not None:
            report['diagnostics']['candidate_file'] = file_fit(rows, 'candidate_file', candidate_bytes, interval)
            if candidate_bytes > raiju_multipart.DIRECT_SHA_LIMIT:
                stable = [row for row in rows if row['state'] == 'STABLE']
                report['diagnostics']['new_upload_simulation'] = dict(
                    checkpoint_guard_seconds=DISPATCH_CHECKPOINT_GUARD_SECONDS,
                    ending_window=ending_multipart_window(rows, interval),
                    stable_polls_by_part_count=dict(Counter(
                        str(row['candidate_parts']) if row.get('candidate_parts') is not None else 'unknown'
                        for row in stable)),
                    partial_only_polls=sum(1 for row in stable if row.get('candidate_parts')
                                           and row.get('candidate_file_result') == 'INSUFFICIENT_SLACK'),
                )
    return report


def collect(engine, count, interval, *, explain=False, candidate_bytes=None, bound=False,
            on_midpoint=None):
    from app import express_priority

    if candidate_bytes is not None and (
            not explain or type(candidate_bytes) is not int or not 0 < candidate_bytes < 2**63):
        raise ValueError('Candidate bytes must be a positive 64-bit integer and require explanations')
    rows, read_seconds = [], []
    initial_grants = express_grant_observation.observe(engine)
    if bound:
        express_grant_observation.require_inactive(initial_grants)
    initial_switch = express_priority.PILOT_ENABLED is True
    initial_preparation = express_priority.OPERATIONAL_PREPARATION or express_priority.preparation_scope() is not None
    next_poll = time.monotonic()
    for index in range(count):
        if index == count - 1 and rows:
            # The observed window starts when the first read returned, not
            # when its connection was opened. A slow first read must not
            # shorten the interval covered by the last real observation.
            next_poll = max(next_poll, first_finished + (count - 1) * interval)
        wait = next_poll - time.monotonic()
        if wait > 0:
            time.sleep(wait)
        started = time.monotonic()
        try:
            rows.append(sample(engine, explain=explain, candidate_bytes=candidate_bytes))
        except (SQLAlchemyError, ValueError, TypeError, KeyError, OverflowError, OSError, RecursionError):
            rows.append(dict(at=models.now(), state='READ_ERROR'))
        # Count read time against the interval, but leave a full interval
        # after an overrun rather than issuing back-to-back catch-up reads.
        finished = time.monotonic()
        if index == 0:
            first_finished = finished
        read_seconds.append(finished - started)
        next_poll = started + interval if finished < started + interval else finished + interval
        if on_midpoint is not None and index == count // 2:
            # Use the time between polls. A slow snapshot must remain visible
            # in actual poll timestamps, not be counted as observer read time.
            on_midpoint()
    final_grants = express_grant_observation.observe(engine)
    if bound and initial_grants != final_grants:
        raise express_grant_observation.GrantConflict
    return dict(summarize(rows, explain=explain, interval=interval, candidate_bytes=candidate_bytes),
                express_grants=dict(start=initial_grants, end=final_grants),
                build_revision=RAIJIN_BUILD_REVISION,
                poll_read_timing=dict(interval_s=interval, samples=len(read_seconds),
                    p95_s=p95(read_seconds),
                    max_s=max(read_seconds), overruns=sum(seconds >= interval for seconds in read_seconds)),
                boot_id=boot_identity(), express_preparation_switch=dict(
                    start=initial_preparation, end=express_priority.OPERATIONAL_PREPARATION or express_priority.preparation_scope() is not None),
                express_pilot_switch=dict(
                    start=initial_switch, end=express_priority.PILOT_ENABLED is True))


def _parse_input(raw):
    if len(raw) > 16384:
        raise ValueError('Oversized first-file report')
    return json.loads(raw.decode('utf-8'), object_pairs_hook=unique_fields)


def _checked_report(data):
    from app import express_priority
    if not express_priority.observer_build():
        raise ValueError('Bound observations require an observer build')
    if (not isinstance(data, dict)
            or data.get('pilot_authorized') is not False or data.get('preparation_authorized') is not False
            or any(type(data.get(k)) is not int or not 0 < data[k] < 2**63
                   for k in ('project_id', 'source_id'))
            or not re.fullmatch('[0-9a-f]{40}', RAIJIN_BUILD_REVISION)
            or data.get('build_revision') != RAIJIN_BUILD_REVISION
            or not data.get('boot_id') or data['boot_id'] != boot_identity()
            or not isinstance(data.get('captured_at'), str)):
        raise ValueError('Invalid first-file report')
    captured = datetime.fromisoformat(data['captured_at'].replace('Z', '+00:00'))
    if captured.utcoffset() is None or captured > models.now():
        raise ValueError('Invalid first-file time')
    return data


def checked_candidate(raw):
    """Read only the redacted proposal; this does not revalidate eligibility."""
    return candidate_identity(_parse_input(raw))


def candidate_identity(data):
    _checked_report(data)
    if (data.get('local_checks_passed') is not True or data.get('reason') not in ('NEW', 'AVAILABLE')
            or type(data.get('size_bytes')) is not int
            or not raiju_multipart.DIRECT_SHA_LIMIT < data['size_bytes'] <= 10 * 1024**4):
        raise ValueError('Invalid proposed file')
    return data['size_bytes'], observation_tag(data.get('candidate_fingerprint'), data['size_bytes'])


def checked_prepared_scope(raw):
    from app.express_pilot_scope import SCOPE_FORMAT
    data = _checked_report(_parse_input(raw))
    size = data.get('bytes')
    if (data.get('reason') != 'MATCH'
            or any(data.get(key) is not True for key in (
                'scope_matches', 'first_file_checked', 'unstarted_checked', 'all_objects_multipart'))
            or type(data.get('scope_format')) is not int or data['scope_format'] != SCOPE_FORMAT
            or not first_file_limits_match(data)):
        raise ValueError('Invalid prepared first file')
    tag = data.get('observation_tag')
    binding = prepared_observation_tag(data.get('scope_fingerprint'), tag, data.get('job_id'), size)
    return size, tag, binding


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--count', type=int, choices=range(1, 721), metavar='1..720', default=1)
    parser.add_argument('--interval', type=int, choices=range(2, 61), metavar='2..60', default=5)
    parser.add_argument('--explain', action='store_true', help='Include aggregate risk-window and freshness diagnostics.')
    candidate = parser.add_mutually_exclusive_group()
    candidate.add_argument('--candidate-bytes', type=int, metavar='BYTES',
                           help='Simulate a size only; requires --explain.')
    candidate.add_argument('--candidate-report', action='store_true',
                           help='Read a successful express_first_file JSON report on stdin; requires --explain.')
    candidate.add_argument('--prepared-scope', action='store_true',
                           help='Read a successful --require-unstarted inspection on stdin; requires --explain.')
    args = parser.parse_args()
    tag = prepared_tag = None
    if args.candidate_report or args.prepared_scope:
        if not args.explain:
            parser.error('First-file reports require --explain')
        try:
            raw = sys.stdin.buffer.read(16385)
            if args.prepared_scope:
                args.candidate_bytes, tag, prepared_tag = checked_prepared_scope(raw)
            else:
                args.candidate_bytes, tag = checked_candidate(raw)
        except (ValueError, OverflowError, RecursionError, OSError):
            parser.error('Expected a successful first-file report from this observer build and VM boot.')
    if args.candidate_bytes is not None and (not args.explain or not 0 < args.candidate_bytes < 2**63):
        parser.error('--candidate-bytes must be positive, fit in 64 bits, and be used with --explain')
    from app.main import engine
    try:
        report = collect(engine, args.count, args.interval, explain=args.explain,
                         candidate_bytes=args.candidate_bytes, bound=tag is not None)
    except express_grant_observation.GrantConflict:
        parser.error('Express grants, previous dispatch or multipart reservation unresolved or changed. Check express_grants with an unbound observation.')
    if tag is not None:
        from app import express_priority
        if not express_priority.observer_build():
            parser.error('Express approval state changed during observation. No bound report was produced.')
        report['diagnostics']['candidate_file']['observation_tag'] = tag
    if prepared_tag is not None:
        report['diagnostics']['candidate_file']['prepared_scope_tag'] = prepared_tag
    print(json.dumps(report))


if __name__ == '__main__':
    main()
