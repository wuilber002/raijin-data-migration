"""Offline triage of Express and global UI evidence, never pilot approval."""
import argparse
import csv
import json
import math
import re
import runpy
import sys
from datetime import timedelta
from pathlib import Path
from zipfile import BadZipFile, ZipFile

from compare_ui_reads import global_evidence, instant

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from app.express_calibration import review_cadence
from app.express_window_calibration import IncompleteObservation, summarize as summarize_window, timestamp
from app.raiju_multipart import DIRECT_SHA_LIMIT, MIB, effective_multipart_part_size
from app.express_sample_contract import (
    DISPATCH_CHECKPOINT_GUARD_SECONDS, MAX_BATCH_PARTS, TTL,
    OCCUPANCY_UNCERTAINTY_REASONS, PENDING_UNCERTAINTY_REASONS, REFERENCE_FILE_BYTES,
    critical_wave_breakdown, first_file_limits_match, limiting_rate_inputs, prepared_observation_tag,
    grant_snapshot, previous_dispatch_hold, protected_load, unique_fields,
)

BUDGET_REASONS = {'OBSERVED', 'AT_RISK', 'INVALID_DEADLINE_INPUT', 'INCOMPLETE_VOLUME',
                  'PENDING_RESTORE_UNCERTAIN', 'OCCUPANCY_UNCERTAIN', 'MISSING_SAMPLES',
                  'STALE_SAMPLES', 'NO_MEASURED_CAPACITY', 'BANDWIDTH_LIMIT_CHANGED'}


def reason_breakdown(diagnostics, key, count):
    reasons = diagnostics.get(key)
    if reasons is None:
        return None
    if (not isinstance(reasons, dict) or not set(reasons) <= BUDGET_REASONS
            or any(type(n) is not int or n <= 0 for n in reasons.values())
            or sum(reasons.values()) != count):
        raise ValueError('Invalid budget reason breakdown')
    return reasons

def lane_evidence(path, observer):
    with ZipFile(path) as bundle:
        return review_cadence(bundle, dict(observer, mode='OBSERVE_ONLY'))


def revision(value):
    return value if isinstance(value, str) and re.fullmatch(r'[0-9a-f]{40}', value) else None


def bundle_runtime(path):
    with ZipFile(path) as archive:
        matches = [entry for entry in archive.infolist() if entry.filename == 'runtime.json']
        if not matches:
            return {}
        if len(matches) != 1 or matches[0].file_size > 1024**2:
            raise ValueError('Invalid runtime evidence')
        metadata = json.loads(archive.read(matches[0]), object_pairs_hook=unique_fields)
    return metadata


def grant_gaps(edges, bundle):
    # Revisions change on both issue and revoke. Equal terminal states
    # alone would miss a grant issued and revoked between two samples.
    gaps = {}
    snapshots = (*edges.values(), bundle)

    def check_hold(key, flags, held):
        reasons = []
        if None in flags:
            reasons.append('UNCONFIRMED')
        if True in flags:
            reasons.append(held)
        if True in flags and False in flags:
            reasons.append('CHANGED')
        if reasons:
            gaps[key] = reasons

    check_hold('multipart_reservation', [(p or {}).get('multipart_reserved') for p in snapshots], 'RESERVED')
    if any(p and p['dispatch']['state'] == 'REVOKED' for p in snapshots):
        check_hold('previous_dispatch', [previous_dispatch_hold(p) for p in snapshots], 'HELD')
    for kind in ('preparation', 'dispatch'):
        points = [edge[kind] if edge is not None else None for edge in snapshots]
        reasons = []
        if any(not point or point['state'] == 'UNCONFIRMED' for point in points):
            reasons.append('UNCONFIRMED')
        if any(point and point['state'] == 'UNREVOKED' for point in points):
            reasons.append('UNREVOKED')
        if len({(point['revision'], point['state']) for point in points if point}) > 1:
            reasons.append('CHANGED')
        if reasons:
            gaps[f'persisted_{kind}_grant'] = reasons
    return gaps


def cadence_gaps(lane):
    if not lane.get('available'):
        if lane.get('reason') == 'RUNTIME_NOT_MATCHED':
            return ['LANE_CADENCE_RUNTIME_NOT_MATCHED']
        return ['LANE_CADENCE_UNAVAILABLE']
    gaps = []
    if not lane['retention_reaches_window_start']:
        gaps.append('LANE_HISTORY_TRUNCATED_IN_WINDOW')
    if lane['longest_unobserved_interval_s'] >= lane['ttl_s']:
        gaps.append('LANE_WINDOW_HAS_TTL_GAP')
    if not lane['eligible_pairs_upper_bound']:
        gaps.append('LANE_NO_ELIGIBLE_MEASUREMENT_PAIR')
    return gaps


def transfer_worker_continuity(bundle, observer):
    """Check the container lifetime separately from the bundle build and VM boot."""
    matches = [entry for entry in bundle.infolist() if entry.filename == 'container-resources.json']
    if len(matches) != 1 or matches[0].file_size > 64 * 1024:
        return 'WORKER_CONTINUITY_UNCONFIRMED'
    try:
        packet = json.loads(bundle.read(matches[0]))
        evidence = packet['evidence']
        if packet['available'] is not True or evidence['boot_id'] != observer['boot_id']:
            return 'WORKER_CONTINUITY_UNCONFIRMED'
        workers = [row for row in evidence['containers'] if row['name'] == 'raijin-transfer-worker']
        if len(workers) != 1 or workers[0]['state'] != 'running':
            return 'WORKER_CONTINUITY_UNCONFIRMED'
        captured, started = timestamp(evidence['generated_at']), timestamp(workers[0]['started_at'])
        start, end = timestamp(observer['start']), timestamp(observer['end'])
        if started > captured:
            return 'WORKER_CONTINUITY_UNCONFIRMED'
        if started > start:
            return 'WORKER_STARTED_AFTER_OBSERVER_START'
        if captured >= end:
            return 'CONTAINER_LIFETIME_COVERS_WINDOW'
    except (KeyError, TypeError, ValueError, AttributeError, OverflowError):
        pass
    return 'WORKER_CONTINUITY_UNCONFIRMED'


def multipart_evidence(path, observer, *, matched_runtime):
    def unavailable(reason):
        return dict(available=False, reason=reason, pilot_authorized=False)

    if not matched_runtime:
        return unavailable('RUNTIME_NOT_MATCHED')
    if observer['start'] == observer['end']:
        return unavailable('EMPTY_OBSERVATION_WINDOW')
    try:
        with ZipFile(path) as bundle:
            report = summarize_window(bundle, observation=dict(observer, mode='OBSERVE_ONLY'))
            if report['available'] or report.get('shared_slot_admissions') is not None:
                continuity = transfer_worker_continuity(bundle, observer)
                if continuity == 'WORKER_STARTED_AFTER_OBSERVER_START':
                    return unavailable(continuity)
                report['worker_continuity'] = continuity
    except IncompleteObservation:
        return unavailable('OBSERVER_WINDOW_NOT_COVERED')
    except (BadZipFile, RuntimeError, KeyError, TypeError, ValueError, AttributeError, OverflowError):
        return unavailable('INVALID_MULTIPART_EVIDENCE')
    if not report['available'] and 'reason' not in report:
        report['reason'] = 'NO_MULTIPART_SAMPLES_IN_OBSERVER_WINDOW'
    return report


def boot_id(value):
    return value if isinstance(value, str) and re.fullmatch(
        r'[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}', value) else None


def multipart_ending_gap(simulation, candidate, stable_tail, duration):
    """Validate the final uninterrupted opportunity, not the best historical one."""
    if not simulation or 'ending_window' not in simulation:
        return 'MULTIPART_END_UNMEASURED'
    window = simulation['ending_window']
    fields = {'parts', 'configured_part_mib', 'polls', 'seconds', 'distinct_measurements'}
    if not isinstance(window, dict) or set(window) != fields:
        raise ValueError('Invalid final multipart window')
    parts, mib = window['parts'], window['configured_part_mib']
    polls, seconds, distinct = window['polls'], window['seconds'], window['distinct_measurements']
    counts = simulation['stable_polls_by_part_count']
    positive = sum(count for key, count in counts.items() if key not in ('0', 'unknown'))
    if (type(stable_tail) is not int or type(polls) is not int or type(distinct) is not int
            or not 0 <= distinct <= polls <= min(positive, stable_tail)
            or type(seconds) not in (int, float) or not math.isfinite(seconds)
            or not 0 <= seconds <= duration or (seconds > 0) != (polls > 1)
            or bool(polls) != bool(parts)):
        raise ValueError('Inconsistent final multipart run')
    if parts is None:
        if mib is not None or (stable_tail and not counts.get('unknown')):
            raise ValueError('Inconsistent missing multipart input')
        return 'MULTIPART_END_UNMEASURED'
    if (not stable_tail or type(parts) is not int or not counts.get(str(parts))
            or type(mib) is not int or not 16 <= mib <= 512):
        raise ValueError('Invalid final multipart configuration')
    size = candidate['size_bytes']
    part_size = effective_multipart_part_size(size, mib * MIB)
    if parts > (size + part_size - 1) // part_size:
        raise ValueError('Final part count exceeds candidate geometry')
    if parts == 0:
        return 'MULTIPART_NO_PART_FITS_AT_END'
    if parts * part_size >= size and not candidate.get('ending_fit', {}).get('fits', True):
        raise ValueError('Full multipart fit contradicts final candidate measurement')
    if distinct < 2:
        return 'MULTIPART_END_NOT_CONFIRMED_ACROSS_MEASUREMENTS'
    return None


def window_evidence(window, start, end, *, file=None):
    """Verify the same deadline inputs for restore deficits and file shortfalls."""
    deadline = instant(window['window_expires_at'])
    checked = instant(window['checked_at'])
    published, valid_until = instant(window['published_at']), instant(window['valid_until'])
    slack, size, rate = window['slack_seconds'], window['cumulative_bytes'], window['conservative_mbps']
    if (not start <= checked <= end or not published <= checked < valid_until
            or type(size) is not int or size < 0
            or any(type(n) not in (int, float) or not math.isfinite(n) for n in (slack, rate))
            or (slack > 0) != (file is not None) or rate <= 0):
        raise ValueError('Invalid critical-window evidence')
    remaining, pending = window.get('window_bytes'), window.get('window_pending_restore_bytes')
    if (remaining is not None or pending is not None) and (
            type(remaining) is not int or type(pending) is not int
            or not 0 <= pending <= remaining <= size):
        raise ValueError('Invalid critical-window byte breakdown')
    limiting = dict(deadline=deadline.isoformat(), cumulative_bytes=size,
                    slack_seconds=slack, conservative_mbps=rate,
                    window_bytes=remaining, window_pending_restore_bytes=pending)
    if file is not None:
        age = (checked - published).total_seconds()
        cost = math.ceil(file['size_bytes'] * 8 / 1_000_000 / rate)
        if (not file['stable_poll_results'].get('INSUFFICIENT_SLACK')
                or file['worst_margin_seconds'] != slack - (cost + age)
                or valid_until > published + TTL
                or 'cost_inputs' not in window or 'pending_uncertainty' in window):
            raise ValueError('Inconsistent whole-file shortfall')
        limiting.update(checked_at=checked.isoformat(), age_seconds=age, file_copy_seconds=cost)
    if 'pending_uncertainty' in window:
        uncertainty = window['pending_uncertainty']
        if not isinstance(uncertainty, str) or uncertainty not in PENDING_UNCERTAINTY_REASONS:
            raise ValueError('Invalid partial restore risk evidence')
        limiting['pending_uncertainty'] = uncertainty
    # Historical observer summaries do not include occupied bytes or
    # the exact operational margin. Report an explicitly optimistic
    # lower bound instead of reconstructing those inputs.
    seconds_left = (deadline - checked).total_seconds()
    megabits = size * 8 / 1_000_000
    limiting['backlog_only'] = dict(
        seconds_to_deadline=seconds_left,
        copy_seconds_at_observed_rate=megabits / rate,
        minimum_mbps_before_deadline=megabits / seconds_left if seconds_left > 0 else None,
    )
    if 'cost_inputs' in window:
        # The budget was computed at publication, not when the
        # observer first saw it. Keep backlog_only at read time.
        load = protected_load(window['cost_inputs'], size, rate,
                              (deadline - published).total_seconds(), slack)
        if load is None:
            raise ValueError('Inconsistent critical-window cost evidence')
        limiting['protected_load'] = load
    if 'wave_breakdown' in window:
        details = critical_wave_breakdown(window['wave_breakdown'], size)
        if details is None:
            raise ValueError('Invalid critical-wave byte attribution')
        limiting['wave_breakdown'] = details
    if 'rate_inputs' in window:
        inputs = limiting_rate_inputs(window['rate_inputs'], rate)
        if inputs is None:
            raise ValueError('Invalid conservative rate inputs')
        limiting['rate_inputs'] = inputs
    return limiting


def observer_evidence(path):
    with open(path, 'rb') as handle:
        raw = handle.read(65537)
    if len(raw) > 65536:
        raise ValueError('Oversized observer evidence')
    data = json.loads(raw, object_pairs_hook=unique_fields)
    start, end = instant(data['start']), instant(data['end'])
    states, polls = data['states'], data['polls']
    allowed = {'STABLE', 'RECOVERING', 'AT_RISK', 'NEW_INPUT', 'EXPIRED',
               'NO_ESTIMATE', 'NO_CURRENT_POINT', 'INVALID_POINT', 'READ_ERROR'}
    if (data['mode'] != 'OBSERVE_ONLY' or start > end or not isinstance(states, dict)
            or not set(states) <= allowed or type(polls) is not int or not 0 < polls <= 720
            or any(type(count) is not int or count <= 0 for count in states.values())
            or sum(states.values()) != polls):
        raise ValueError('Invalid shadow sample summary')
    gaps = []
    if end - start < timedelta(minutes=10) or polls < 121:
        gaps.append('SHORT_OBSERVER_SAMPLE')
    if not states.get('STABLE'):
        gaps.append('NO_STABLE_CAPACITY_OBSERVED')
    if states.get('AT_RISK'):
        gaps.append('RESTORE_RISK_OBSERVED')
    if any(states.get(state) for state in ('READ_ERROR', 'INVALID_POINT', 'NO_CURRENT_POINT')):
        gaps.append('OBSERVER_EVIDENCE_GAPS')
    latest, observed, delay = (data.get(field) for field in (
        'latest_inputs_seen', 'observed_inputs', 'first_seen_p95_s'))
    if any(value is not None and (type(value) is not int or not 0 <= value <= polls)
           for value in (latest, observed)):
        raise ValueError('Invalid observation counts')
    if delay is not None and (type(delay) not in (int, float) or not math.isfinite(delay)
                              or delay < 0 or delay > (end - start).total_seconds() or not observed):
        raise ValueError('Invalid observation delay')
    if latest is None or observed is None:
        gaps.append('PHYSICAL_SAMPLE_COUNTS_MISSING')
    elif latest < 2 or observed < 2:
        gaps.append('TOO_FEW_NEW_PHYSICAL_SAMPLES')
    if delay is None:
        gaps.append('FIRST_VISIBILITY_DELAY_UNMEASURED')
    if states.get('EXPIRED'):
        gaps.append('EXPIRED_BUDGET_OBSERVED')
    if states.get('NO_ESTIMATE'):
        gaps.append('RESTORE_BUDGET_UNAVAILABLE')
    diagnostics = data.get('diagnostics')
    if not isinstance(diagnostics, dict):
        gaps.append('EXPLAIN_NOT_COLLECTED')
        diagnostics = {}
    first_seen_timing = diagnostics.get('first_seen_timing')
    if first_seen_timing is not None:
        pairs = ('sample_to_computed', 'computed_to_first_read')
        if (not isinstance(first_seen_timing, dict)
                or set(first_seen_timing) != {'samples'} | {
                    f'{stage}_{suffix}_s' for stage in pairs for suffix in ('p95', 'max')}
                or type(first_seen_timing['samples']) is not int
                or first_seen_timing['samples'] != observed):
            raise ValueError('Invalid first-seen timing')
        for stage in pairs:
            p95_stage, max_stage = (first_seen_timing[f'{stage}_{key}_s'] for key in ('p95', 'max'))
            if observed == 0:
                if delay is not None or p95_stage is not None or max_stage is not None:
                    raise ValueError('Unexpected timing without first-seen samples')
            elif (delay is None or any(type(value) not in (int, float) or not math.isfinite(value)
                                       for value in (p95_stage, max_stage))
                  or not 0 <= p95_stage <= min(delay, max_stage)
                  or max_stage > (end - start).total_seconds()):
                raise ValueError('Inconsistent first-seen timing')
    reasons = {
        'no_estimate': reason_breakdown(diagnostics, 'no_estimate_reasons', states.get('NO_ESTIMATE', 0)),
        'expired': reason_breakdown(diagnostics, 'expired_reasons', states.get('EXPIRED', 0)),
    }
    if (reasons['no_estimate'] or {}).get('BANDWIDTH_LIMIT_CHANGED'):
        gaps.append('BANDWIDTH_BASIS_CHANGED_DURING_OBSERVATION')
    pending = diagnostics.get('pending_uncertainty_reasons')
    if pending is not None and (
            not isinstance(pending, dict) or not set(pending) <= PENDING_UNCERTAINTY_REASONS
            or any(type(n) is not int or n <= 0 for n in pending.values())
            or sum(pending.values()) > (reasons['no_estimate'] or {}).get('PENDING_RESTORE_UNCERTAIN', 0)):
        raise ValueError('Invalid pending restore reason breakdown')
    reasons['pending_uncertainty'] = pending
    occupancy = diagnostics.get('occupancy_uncertainty_reasons')
    occupancy_total = sum((reasons[key] or {}).get('OCCUPANCY_UNCERTAIN', 0) for key in ('no_estimate', 'expired'))
    if occupancy is not None and (
            not isinstance(occupancy, dict) or not set(occupancy) <= OCCUPANCY_UNCERTAINTY_REASONS
            or any(type(n) is not int or n <= 0 for n in occupancy.values())
            or sum(occupancy.values()) > occupancy_total):
        raise ValueError('Invalid occupancy reason breakdown')
    reasons['occupancy_uncertainty'] = occupancy
    def file_evidence(evidence, label):
        if evidence is None:
            if label == 'REFERENCE_FILE' and states.get('STABLE'):
                gaps.append('REFERENCE_FILE_NOT_MEASURED')
            return None
        results = evidence['stable_poll_results']
        if (type(evidence['size_bytes']) is not int or not 0 < evidence['size_bytes'] < 2**63
                or not isinstance(results, dict) or not set(results) <= {'WOULD_FIT', 'INSUFFICIENT_SLACK'}
                or any(type(n) is not int or n <= 0 for n in results.values())
                or sum(results.values()) != states.get('STABLE', 0)):
            raise ValueError('Invalid file-fit evidence')
        margin = evidence.get('worst_margin_seconds')
        if margin is not None and (
                type(margin) not in (int, float) or not math.isfinite(margin) or not results
                or (margin <= 0) != bool(results.get('INSUFFICIENT_SLACK'))):
            raise ValueError('Invalid reference-file margin')
        fit_run = evidence.get('longest_sampled_fit_run_seconds')
        if fit_run is not None and (type(fit_run) not in (int, float) or not math.isfinite(fit_run)
                or not 0 <= fit_run <= (end - start).total_seconds()
                or (fit_run > 0 and results.get('WOULD_FIT', 0) < 2)):
            raise ValueError('Invalid reference-file fit duration')
        fit_inputs = evidence.get('max_distinct_measurements_in_fit_run')
        if fit_inputs is not None and (type(fit_inputs) is not int
                or not 0 <= fit_inputs <= results.get('WOULD_FIT', 0)
                or (fit_inputs > 1 and fit_run in (None, 0))):
            raise ValueError('Invalid reference-file measurement count')
        if label == 'REFERENCE_FILE' and evidence['size_bytes'] != REFERENCE_FILE_BYTES:
            gaps.append('REFERENCE_FILE_SIZE_NOT_COMPARABLE')
        elif states.get('STABLE') and not results.get('WOULD_FIT'):
            gaps.append(f'{label}_NEVER_FITS_OBSERVED_SLACK')
        elif results.get('WOULD_FIT') and fit_run == 0:
            gaps.append(f'{label}_FITS_ONLY_ISOLATED_POLLS')
        elif fit_run and fit_inputs is not None and fit_inputs < 2:
            gaps.append(f'{label}_FIT_NOT_CONFIRMED_ACROSS_MEASUREMENTS')
        result = dict(size_bytes=evidence['size_bytes'], stable_poll_results=results,
                    worst_margin_seconds=margin, longest_sampled_fit_run_seconds=fit_run,
                    max_distinct_measurements_in_fit_run=fit_inputs)
        if 'shortfall_window' in evidence:
            result['shortfall_window'] = window_evidence(evidence['shortfall_window'], start, end, file=result)
        if label == 'CANDIDATE_FILE':
            result['multipart_size_eligible'] = evidence['size_bytes'] > DIRECT_SHA_LIMIT
            result['direct_copy_limit_bytes'] = DIRECT_SHA_LIMIT
            if not result['multipart_size_eligible']:
                gaps.append('CANDIDATE_BELOW_MULTIPART_MINIMUM')
            ending = evidence.get('ending_fit')
            if ending is None:
                gaps.append('CANDIDATE_ENDING_FIT_UNMEASURED')
            else:
                if not isinstance(ending, dict) or set(ending) != {'fits', 'seconds', 'distinct_measurements'}:
                    raise ValueError('Invalid ending candidate measurement')
                seconds, distinct = ending['seconds'], ending['distinct_measurements']
                if (type(ending['fits']) is not bool or type(seconds) not in (float, int)
                        or not math.isfinite(seconds) or not 0 <= seconds <= (fit_run or 0)
                        or type(distinct) is not int or not 0 <= distinct <= (fit_inputs or 0)
                        or (distinct > 1 and seconds == 0)
                        or (not ending['fits'] and (seconds or distinct))
                        or (not ending['fits'] and results.get('WOULD_FIT') == polls)
                        or (ending['fits'] and not results.get('WOULD_FIT'))):
                    raise ValueError('Invalid ending candidate measurement')
                result['ending_fit'] = ending
                if not ending['fits']:
                    gaps.append('CANDIDATE_NOT_FITTING_AT_WINDOW_END')
                elif distinct < 2:
                    gaps.append('CANDIDATE_ENDING_FIT_NOT_CONFIRMED_ACROSS_MEASUREMENTS')
        return result

    reference = file_evidence(diagnostics.get('reference_file'), 'REFERENCE_FILE')
    candidate = file_evidence(diagnostics.get('candidate_file'), 'CANDIDATE_FILE')
    tag = diagnostics['candidate_file'].get('observation_tag') if candidate is not None else None
    prepared_tag = None
    if candidate is not None and 'prepared_scope_tag' in diagnostics['candidate_file']:
        prepared_tag = diagnostics['candidate_file']['prepared_scope_tag']
        if not isinstance(prepared_tag, str) or not re.fullmatch('[0-9a-f]{64}', prepared_tag):
            raise ValueError('Invalid prepared observation')
        candidate['prepared_scope_observed'] = True
    simulation = diagnostics.get('new_upload_simulation')
    if simulation is not None:
        if (not candidate or not candidate['multipart_size_eligible'] or not isinstance(simulation, dict)
                or set(simulation) - {'ending_window'} != {
                    'stable_polls_by_part_count', 'partial_only_polls', 'checkpoint_guard_seconds'}):
            raise ValueError('Invalid multipart simulation')
        counts = simulation['stable_polls_by_part_count']
        partial = simulation['partial_only_polls']
        guard = simulation['checkpoint_guard_seconds']
        if (type(guard) is not int or guard <= 0 or not isinstance(counts, dict)
                or not (set(counts) - {'unknown'}) <= {str(i) for i in range(MAX_BATCH_PARTS + 1)}
                or any(type(n) is not int or n <= 0 for n in counts.values())
                or sum(counts.values()) != states.get('STABLE', 0)):
            raise ValueError('Invalid multipart simulation counts')
        fits = sum(counts.get(str(n), 0) for n in range(1, MAX_BATCH_PARTS + 1))
        if guard != DISPATCH_CHECKPOINT_GUARD_SECONDS:
            gaps.append('MULTIPART_GUARD_MISMATCH')
        whole = candidate['stable_poll_results']
        if (type(partial) is not int or not 0 <= partial <= min(fits, whole.get('INSUFFICIENT_SLACK', 0))
                or fits - partial > whole.get('WOULD_FIT', 0)):
            raise ValueError('Inconsistent partial fit count')
        candidate['new_upload_simulation'] = simulation
    steady = diagnostics.get('longest_sampled_stable_run_seconds')
    ending = diagnostics.get('ending_stable_run_polls')
    if steady is not None and (type(steady) not in (int, float) or not math.isfinite(steady)
            or not 0 <= steady <= (end - start).total_seconds()
            or (steady > 0 and states.get('STABLE', 0) < 2)):
        raise ValueError('Invalid stable run duration')
    if ending is not None and (type(ending) is not int or not 0 <= ending <= states.get('STABLE', 0)):
        raise ValueError('Invalid final stable run')
    if candidate and candidate['multipart_size_eligible']:
        if simulation and 'ending_window' in simulation and not ending and states.get('STABLE') == polls:
            raise ValueError('Stable observation cannot end without a stable poll')
        duration = steady if steady is not None else (end - start).total_seconds()
        gap = multipart_ending_gap(simulation, candidate, ending, duration)
        if gap:
            gaps.append(gap)
    interrupted = diagnostics.get('interrupted_poll_gaps')
    max_gap = diagnostics.get('max_poll_gap_seconds')
    if interrupted is not None and (type(interrupted) is not int or not 0 <= interrupted < polls):
        raise ValueError('Invalid interrupted poll count')
    if max_gap is not None and (type(max_gap) not in (int, float) or not math.isfinite(max_gap)
                                or max_gap < 0):
        raise ValueError('Invalid poll gap')
    if interrupted:
        gaps.append('OBSERVER_POLL_INTERRUPTED')
    freshness = {}
    for key, state in (('expired_with_newer_input', 'EXPIRED'),
                       ('at_risk_with_newer_input', 'AT_RISK'),
                       ('at_risk_without_valid_window', 'AT_RISK')):
        count = diagnostics.get(key)
        if count is not None and (type(count) is not int or not 0 <= count <= states.get(state, 0)):
            raise ValueError('Invalid freshness counts')
        freshness[key] = count
    early = diagnostics.get('expired_with_newer_input_seen_before_expiry')
    if early is not None and (type(early) is not int or freshness['expired_with_newer_input'] is None
                              or not 0 <= early <= freshness['expired_with_newer_input']
                              or (early and polls == states.get('EXPIRED'))):
        raise ValueError('Invalid early visibility count')
    freshness['expired_with_newer_input_seen_before_expiry'] = early
    expired_age = diagnostics.get('max_expired_by_seconds')
    if expired_age is not None and (type(expired_age) not in (int, float)
            or not math.isfinite(expired_age) or expired_age < 0 or not states.get('EXPIRED')):
        raise ValueError('Invalid expired budget age')
    freshness['max_expired_by_seconds'] = expired_age
    changed = diagnostics.get('changed_inputs_without_newer_timestamp')
    if changed is not None and (not isinstance(changed, dict) or not set(changed) <= set(states)
            or any(type(count) is not int or not 0 < count <= states[state]
                   for state, count in changed.items())):
        raise ValueError('Invalid revised measurement counts')
    freshness['changed_inputs_without_newer_timestamp'] = changed
    window = diagnostics.get('worst_at_risk_window')
    limiting = None
    if states.get('AT_RISK'):
        if not isinstance(window, dict):
            gaps.append('MISSING_CRITICAL_WINDOW')
        else:
            limiting = window_evidence(window, start, end)
    edges = data.get('express_grants', dict(start=None, end=None))
    if not isinstance(edges, dict) or set(edges) != {'start', 'end'}:
        raise ValueError('Invalid observer grant edges')
    switches = dict(express_grants={key: grant_snapshot(value) for key, value in edges.items()})
    for key in ('express_pilot_switch', 'express_preparation_switch'):
        switch = data.get(key)
        if switch is not None and (not isinstance(switch, dict) or set(switch) != {'start', 'end'}
                                   or any(type(value) is not bool for value in switch.values())):
            raise ValueError('Invalid observer switch evidence')
        switches[key] = switch
    if candidate is not None and 'local_review' in diagnostics['candidate_file']:
        review = diagnostics['candidate_file']['local_review']
        if (not isinstance(review, dict) or set(review) != {'state', 'before', 'after'}
                or review['state'] not in ('NEW', 'AVAILABLE')
                or not candidate['multipart_size_eligible'] or candidate['size_bytes'] > 10 * 1024**4
                or not isinstance(tag, str) or not re.fullmatch('[0-9a-f]{64}', tag)
                or prepared_tag is not None or grant_gaps(edges, edges['end'])
                or any(switches[k] != dict(start=False, end=False)
                       for k in ('express_pilot_switch', 'express_preparation_switch'))):
            raise ValueError('Invalid local first-file review')
        before, after = instant(review['before']), instant(review['after'])
        if not before <= start <= end <= after:
            raise ValueError('First-file review does not bracket observation')
        candidate['local_review'] = dict(state=review['state'], before=before.isoformat(), after=after.isoformat())
    read_timing = data.get('poll_read_timing')
    if read_timing is not None:
        if not isinstance(read_timing, dict) or set(read_timing) != {
                'interval_s', 'samples', 'p95_s', 'max_s', 'overruns'}:
            raise ValueError('Invalid observer read timing')
        interval, count, p95, maximum, overruns = (read_timing[key] for key in (
            'interval_s', 'samples', 'p95_s', 'max_s', 'overruns'))
        if (type(interval) is not int or not 2 <= interval <= 60
                or type(count) is not int or count != polls
                or any(type(value) not in (float, int) or not math.isfinite(value) for value in (p95, maximum))
                or not 0 <= p95 <= maximum
                or type(overruns) is not int or not 0 <= overruns <= polls
                or (maximum >= interval) != bool(overruns)
                or (p95 >= interval) != (overruns > polls - math.ceil(.95 * polls))):
            raise ValueError('Inconsistent observer read timing')
        if overruns:
            gaps.append('OBSERVER_READS_EXCEEDED_POLL_INTERVAL')
    return dict(start=start.isoformat(), end=end.isoformat(), polls=polls, states=states,
                **switches,
                poll_read_timing=read_timing,
                first_seen_timing=first_seen_timing,
                build_revision=revision(data.get('build_revision')), boot_id=boot_id(data.get('boot_id')),
                latest_inputs_seen=latest, observed_inputs=observed, first_seen_p95_s=delay,
                critical_window=limiting, freshness=freshness, reference_file=reference,
                budget_reasons=reasons, **({'candidate_file': candidate} if candidate is not None else {}),
                sampled_stability=dict(longest_run_seconds=steady, ending_run_polls=ending,
                                       interrupted_poll_gaps=interrupted, max_poll_gap_seconds=max_gap),
                gaps=gaps), tag, prepared_tag


def candidate_scope_evidence(path, candidate, *, expected_build, expected_boot, observer_end,
                             observed_tag, prepared_tag):
    """Compare the proposal and byte count without disclosing local identifiers."""
    with open(path, 'rb') as handle:
        raw = handle.read(65537)
    if len(raw) > 65536:
        raise ValueError('Oversized scope evidence')
    scope = json.loads(raw, object_pairs_hook=unique_fields)
    if (not isinstance(scope, dict) or scope.get('scope_matches') is not True
            or scope.get('pilot_authorized') is not False or scope.get('reason') != 'MATCH'
            or type(scope.get('scope_format')) is not int or scope['scope_format'] != 1
            or not isinstance(scope.get('scope_fingerprint'), str)
            or not re.fullmatch(r'[0-9a-f]{64}', scope['scope_fingerprint'])):
        raise ValueError('Invalid candidate scope evidence')
    job, objects, size = (scope.get(key) for key in ('job_id', 'objects', 'bytes'))
    if (type(job) is not int or not 1 <= job < 2**63 or type(objects) is not int or not 1 <= objects <= 100
            or type(size) is not int or not 0 <= size < 2**63):
        raise ValueError('Invalid candidate scope totals')
    result = dict(job_id=job, inspected_objects=objects, inspected_bytes=size, size_matches=False)
    build, boot = revision(scope.get('build_revision')), boot_id(scope.get('boot_id'))
    if not all((build, boot, expected_build, expected_boot)):
        return dict(result, reason='CANDIDATE_SCOPE_RUNTIME_UNCONFIRMED')
    if build != expected_build or boot != expected_boot:
        return dict(result, reason='CANDIDATE_SCOPE_RUNTIME_MISMATCH')
    if objects != 1:
        return dict(result, reason='CANDIDATE_SCOPE_NOT_SINGLETON')
    if candidate is None:
        return dict(result, reason='CANDIDATE_MEASUREMENT_MISSING')
    measured = candidate['size_bytes']
    if measured != size:
        return dict(result, reason='CANDIDATE_SCOPE_SIZE_MISMATCH', measured_bytes=measured)
    if not candidate['multipart_size_eligible'] or scope.get('all_objects_multipart') is not True:
        return dict(result, reason='CANDIDATE_SCOPE_NOT_MULTIPART', measured_bytes=measured, size_matches=True)
    result.update(measured_bytes=measured, size_matches=True)
    captured = scope.get('captured_at')
    if captured is None:
        return dict(result, reason='CANDIDATE_SCOPE_CAPTURE_TIME_UNCONFIRMED')
    at = instant(captured)
    if at < instant(observer_end):
        return dict(result, reason='CANDIDATE_SCOPE_CAPTURE_BEFORE_OBSERVER_END')
    if scope.get('first_file_checked') is not True:
        return dict(result, reason='FIRST_FILE_BINDING_UNCONFIRMED')
    if not first_file_limits_match(scope):
        if prepared_tag is not None:
            result['prepared_scope_matches'] = False
        return dict(result, reason='FIRST_FILE_LIMITS_UNCONFIRMED')
    scope_tag = scope.get('observation_tag')
    if not all(isinstance(tag, str) and re.fullmatch('[a-f0-9]{64}', tag)
               for tag in (scope_tag, observed_tag)):
        return dict(result, reason='FIRST_FILE_OBSERVATION_UNBOUND')
    if scope_tag != observed_tag:
        return dict(result, reason='FIRST_FILE_OBSERVATION_MISMATCH', observation_matches=False)
    if prepared_tag is not None or 'unstarted_checked' in scope:
        if scope.get('unstarted_checked') is not True or scope.get('preparation_authorized') is not False:
            return dict(result, reason='UNSTARTED_SCOPE_UNCONFIRMED', prepared_scope_matches=False)
        if prepared_tag is None:
            return dict(result, reason='PREPARED_SCOPE_UNBOUND', prepared_scope_matches=False)
        if prepared_tag != prepared_observation_tag(scope['scope_fingerprint'], scope_tag, job, size):
            return dict(result, reason='PREPARED_SCOPE_CHANGED', prepared_scope_matches=False)
        result['prepared_scope_matches'] = True
    return dict(result, reason='SINGLE_OBJECT_SIZE_MATCH', observation_matches=True, inspected_at=at.isoformat())


def rollback_pairing(executions):
    if len(executions) != 2:
        return 'COVERAGE_INCOMPLETE'
    listing, parked = executions['staged_discovery'], executions['parked_multipart']
    if listing['identifier'] != parked['identifier']:
        return 'SEPARATE_MAINTENANCE_EXECUTIONS'
    # Both baselines must precede both post-update captures. The single
    # global reservation may belong to one of these batches, or neither.
    if (listing['job'] == parked['job']
            or max(listing['before'], parked['before']) >= min(listing['after'], parked['after'])
            or any(listing[key] != parked[key] for key in (
                'generation', 'baseline_revision', 'target_revision', 'schema', 'lineage',
                'global_fence', 'authorization', 'global_drain'))
            or (listing['configuration'] == parked['configuration']
                and any(listing[key] != parked[key] for key in (
                    'configuration_revision', 'configuration_scope', 'owner_holds')))
            or (listing['in_batch'] and parked['in_batch'])):
        return 'INCONSISTENT_MAINTENANCE_EVIDENCE'
    # Preservation across a restart does not demonstrate an artifact change.
    if listing['baseline_revision'] == listing['target_revision']:
        return 'UNCHANGED_WORKER_REVISION'
    return 'SAME_MAINTENANCE_EXECUTION'


def rollback_evidence(discovery, multipart, *, reviewed_revision):
    compare = (runpy.run_path(str(Path(__file__).with_name('compare-express-rollback.py')))['compare']
               if discovery is not None or multipart is not None else None)
    report, executions = {}, {}
    for name, pair, options in (
        ('staged_discovery', discovery, {'require_staged_discovery': True}),
        ('parked_multipart', multipart, {'require_checkpoint': True}),
    ):
        if pair is None:
            report[name] = dict(state='NOT_PROVIDED')
            continue
        try:
            result = compare(*pair, include_execution=True, **options)
        except (OSError, csv.Error, ValueError, KeyError, TypeError, AttributeError, StopIteration, OverflowError):
            report[name] = dict(state='INVALID_CAPTURE')
            continue
        state = ('CHANGED' if not result['evidence_matches'] else
                 'INSUFFICIENT_COVERAGE' if result.get('missing_required_coverage') else 'PRESERVED')
        target = result['target_revision']
        revision_match = target == reviewed_revision if reviewed_revision else None
        if state == 'PRESERVED' and revision_match is not True:
            state = 'REVIEWED_REVISION_UNCONFIRMED' if revision_match is None else 'TARGET_REVISION_MISMATCH'
        if state == 'PRESERVED':
            executions[name] = result['_maintenance_execution']
        report[name] = dict(state=state, job_id=result['job_id'], target_revision=target,
                            target_revision_matches=revision_match,
                            changed_fields=result['changed_fields'],
                            baseline_coverage=result['baseline_coverage'],
                            missing_coverage=result.get('missing_required_coverage', []))
    return report, rollback_pairing(executions)


def operational_checklist(observer, runtime_gaps, lane_gaps, multipart, candidate_scope, *, ui_deferred):
    timing_gaps = []
    if not multipart.get('available'):
        timing_gaps.append(multipart.get('reason', 'MULTIPART_BASELINE_UNAVAILABLE'))
    elif multipart.get('worker_continuity') != 'CONTAINER_LIFETIME_COVERS_WINDOW':
        timing_gaps.append('WORKER_CONTINUITY_UNCONFIRMED')
    if multipart.get('invalid_lines'):
        timing_gaps.append('MULTIPART_BASELINE_INVALID_LINES')
    if multipart.get('available') and not any(
            group['lane'] == 'ordinary' for group in multipart['groups']):
        timing_gaps.append('ORDINARY_BATCH_BASELINE_MISSING')
    if multipart.get('reservation_duration_unknown'):
        timing_gaps.append('RESERVATION_DURATION_UNCONFIRMED')
    if multipart.get('unconfirmed_commit_events'):
        timing_gaps.append('MULTIPART_COMMIT_UNCONFIRMED')
    events = multipart.get('express_timing_events', {})
    for kind in ('reservation', 'batch', 'commit'):
        if events.get(kind):
            timing_gaps.append(f'EXPRESS_{kind.upper()}_DURING_OBSERVATION')
    scope_reason = (candidate_scope or {}).get('reason', 'CANDIDATE_SCOPE_NOT_PROVIDED')
    pending = dict(
        evidence_pairing=list(runtime_gaps),
        observer_capacity=list(observer['gaps']),
        lane_cadence=list(lane_gaps),
        multipart_baseline=timing_gaps,
        candidate_scope=[] if scope_reason == 'SINGLE_OBJECT_SIZE_MATCH' else [scope_reason],
        required_manual_checks=[
            'UI_ASYNC_ACCEPTANCE_DEFERRED' if ui_deferred else 'UI_ASYNC_ACCEPTANCE_REVIEW',
            'OPERATIONAL_ROLLBACK_REHEARSAL',
            'EXACT_SCOPE_AND_OPERATOR_AUTHORIZATION',
        ],
    )
    return {name: reasons for name, reasons in pending.items() if reasons}


def review(observer_path, bundle_path, minutes=10, *, express_only=False, candidate_scope=None,
           rollback_discovery=None, rollback_multipart=None):
    observer, observed_tag, prepared_tag = observer_evidence(observer_path)
    runtime = bundle_runtime(bundle_path)
    build = revision(runtime.get('build_revision'))
    observer_boot = observer.pop('boot_id')
    bundle_boot = boot_id(runtime.get('boot_id'))
    gaps = []
    if not observer['build_revision'] or not build:
        gaps.append('BUILD_REVISION_UNCONFIRMED')
    elif observer['build_revision'] != build:
        gaps.append('BUILD_REVISION_MISMATCH')
    boot_matches = observer_boot == bundle_boot if observer_boot and bundle_boot else None
    if boot_matches is None:
        gaps.append('VM_BOOT_UNCONFIRMED')
    elif not boot_matches:
        gaps.append('VM_BOOT_MISMATCH')
    lane = (lane_evidence(bundle_path, dict(observer, boot_id=observer_boot)) if not gaps
            else dict(available=False, reason='RUNTIME_NOT_MATCHED'))
    lane_gaps = cadence_gaps(lane)
    multipart = multipart_evidence(bundle_path, dict(observer, boot_id=observer_boot),
                                   matched_runtime=not gaps)
    runtime_gaps = gaps.copy()
    binding = {}
    if candidate_scope is not None:
        binding['candidate_scope'] = candidate_scope_evidence(
            candidate_scope, observer.get('candidate_file'), expected_build=build if not gaps else None,
            expected_boot=bundle_boot if not gaps else None, observer_end=observer['end'],
            observed_tag=observed_tag, prepared_tag=prepared_tag)
        if binding['candidate_scope']['reason'] != 'SINGLE_OBJECT_SIZE_MATCH':
            gaps.append(binding['candidate_scope']['reason'])
    checklist = operational_checklist(observer, runtime_gaps, lane_gaps, multipart, binding.get('candidate_scope'),
                                      ui_deferred=express_only)
    binding['bundle_express_grants'] = grant_snapshot(runtime.get('express_grants'))
    checklist.update(grant_gaps(observer['express_grants'], binding['bundle_express_grants']))
    index = runtime.get('express_restore_index')
    if index not in ('READY', 'MISSING', 'INCOMPATIBLE'):
        index = 'UNCONFIRMED'
    binding['bundle_restore_index'] = index
    if runtime_gaps:
        checklist['restore_protection_index'] = ['RUNTIME_NOT_MATCHED']
    elif index != 'READY':
        checklist['restore_protection_index'] = [index]
    for gate in ('pilot', 'preparation'):
        enabled = runtime.get(f'express_{gate}_enabled')
        mode = 'DISABLED' if enabled is False else 'ENABLED' if enabled is True else 'UNCONFIRMED'
        binding[f'bundle_{gate}_mode'] = mode
        if mode != 'DISABLED':
            checklist[f'runtime_{gate}_switch'] = [mode]
        edges = observer[f'express_{gate}_switch']
        if edges is None:
            checklist[f'observer_{gate}_switch'] = ['UNCONFIRMED']
        elif edges['start'] != edges['end']:
            checklist[f'observer_{gate}_switch'] = ['CHANGED']
        elif edges['start']:
            checklist[f'observer_{gate}_switch'] = ['ENABLED']
    rollback, pairing = rollback_evidence(rollback_discovery, rollback_multipart,
                                          reviewed_revision=build if not runtime_gaps else None)
    binding['rollback_database_evidence'] = rollback
    binding['rollback_capture_pairing'] = pairing
    rollback_gaps = {name: result['state'] for name, result in rollback.items()
                     if result['state'] != 'PRESERVED'}
    if pairing not in ('SAME_MAINTENANCE_EXECUTION', 'COVERAGE_INCOMPLETE'):
        rollback_gaps['pairing'] = pairing
    if rollback_gaps:
        checklist['rollback_database_evidence'] = rollback_gaps
    if express_only:
        return dict(pilot_authorized=False, ui_async_review='DEFERRED', gaps=gaps,
                    observer=observer, bundle_build_revision=build, vm_boot_matches=boot_matches,
                    lane_cadence=lane, lane_cadence_gaps=lane_gaps, multipart_calibration=multipart,
                    operational_checklist=checklist,
                    manual_review_required=['SAME_VM_AND_REVISION',
                        'APPROVED_SCOPE_AND_DESTINATION', 'RESTORE_RISK_AND_RECOVERY',
                        'AUTHORIZED_PILOT_AND_ROLLBACK'], **binding)
    ui = global_evidence(bundle_path, minutes)
    observer_window = instant(observer['start']), instant(observer['end'])
    ui_window = instant(ui['start']), instant(ui['end'])
    shared_end = min(observer_window[1], ui_window[1])
    shared_start = max(observer_window[0], shared_end - timedelta(minutes=minutes))
    oldest = instant(ui['oldest_sample']) if ui['timing_history_available'] else shared_end
    overlap = (max(timedelta(), shared_end - max(shared_start, oldest))
               if oldest < shared_end else timedelta())
    timing_started = ui.get('timing_started_at')
    if timing_started and instant(timing_started) > observer_window[0]:
        gaps.append('HTTP_HISTORY_STARTED_AFTER_OBSERVER_START')
    retained_at = ui.get('oldest_retained_at')
    if retained_at and instant(retained_at) > shared_start:
        gaps.append('HTTP_HISTORY_POSSIBLY_TRUNCATED')
    if not overlap:
        gaps.append('UI_TIMING_HISTORY_UNAVAILABLE' if not ui['timing_history_available']
                    else 'EVIDENCE_WINDOWS_DO_NOT_OVERLAP')
        concurrent_ui = None
    else:
        if overlap < timedelta(minutes=10):
            gaps.append('SHORT_CONCURRENT_WINDOW')
        concurrent_ui = ui if (shared_start, shared_end) == ui_window else global_evidence(
            bundle_path, minutes, within=observer_window)
    unconfirmed = [panel['family'] for panel in ui['panels']
                   if panel['route_verification']['state'] != 'RECORDED']
    if unconfirmed:
        gaps.append('GLOBAL_ROUTE_VERIFICATION_UNCONFIRMED')
    concurrent_gaps = None
    late_verifications = None
    if concurrent_ui is not None:
        concurrent_gaps = {panel['family']: panel['gaps'] for panel in concurrent_ui['panels']
                           if panel['gaps']}
        if concurrent_gaps:
            gaps.append('CONCURRENT_UI_PANEL_GAPS')
        earliest_covered = max(shared_start, oldest)
        late_verifications = {}
        for panel in concurrent_ui['panels']:
            verification = panel['route_verification']
            if verification['state'] != 'RECORDED':
                continue
            verified_at = instant(verification['verified_at'])
            if verified_at > earliest_covered:
                late_verifications[panel['family']] = (
                    'AFTER_WINDOW' if verified_at >= shared_end else 'DURING_WINDOW')
        if late_verifications:
            gaps.append('ROUTE_VERIFIED_AFTER_CONCURRENT_START')
        control = concurrent_ui['control']
        if (not control['available'] or control['consecutive_failures'] is None
                or not control['capture_enabled'] or not control['baseline_complete']):
            gaps.append('CONSOLIDATOR_HEALTH_UNCONFIRMED')
        else:
            if instant(control['observed_at']) < shared_end:
                gaps.append('CONSOLIDATOR_CAPTURE_BEFORE_CONCURRENT_END')
            if control['consecutive_failures'] or control['last_error_in_http_window']:
                gaps.append('CONSOLIDATOR_FAILURE_EVIDENCE')
    ui_gaps = [reason for reason in gaps if reason not in runtime_gaps
               and reason not in checklist.get('candidate_scope', [])]
    if ui_gaps:
        checklist['ui_async_evidence'] = ui_gaps
    return dict(pilot_authorized=False, overlap_seconds=overlap.total_seconds(), gaps=gaps,
                observer=observer, bundle_build_revision=build, vm_boot_matches=boot_matches,
                global_ui=ui, concurrent_ui=concurrent_ui,
                concurrent_panel_gaps=concurrent_gaps, lane_cadence=lane, lane_cadence_gaps=lane_gaps,
                multipart_calibration=multipart,
                operational_checklist=checklist,
                route_verification_unconfirmed=unconfirmed,
                concurrent_late_route_verifications=late_verifications,
                manual_review_required=['SAME_VM_AND_REVISION', 'UI_EQUIVALENCE_AND_PUBLICATION_LATENCY',
                    'UI_CONCURRENT_LOAD_AND_CONSOLIDATOR_ERRORS', 'APPROVED_SCOPE_AND_DESTINATION',
                    'RESTORE_RISK_AND_RECOVERY', 'AUTHORIZED_PILOT_AND_ROLLBACK'], **binding)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('observer_json')
    parser.add_argument('diagnostic_bundle')
    parser.add_argument('--minutes', type=int, choices=range(1, 61), default=10, metavar='1..60')
    parser.add_argument('--express-only', action='store_true',
                        help='Review Express evidence without assessing UI-ASYNC coverage.')
    parser.add_argument('--candidate-scope', help='Compare with a scope inspection JSON for the first pilot object.')
    parser.add_argument('--rollback-discovery', nargs=2, metavar=('BEFORE', 'AFTER'),
                        help='Validate original rollback CSV captures for a staged discovery.')
    parser.add_argument('--rollback-multipart', nargs=2, metavar=('BEFORE', 'AFTER'),
                        help='Validate original rollback CSV captures for a parked multipart copy.')
    args = parser.parse_args()
    try:
        print(json.dumps(review(args.observer_json, args.diagnostic_bundle, args.minutes,
                                express_only=args.express_only, candidate_scope=args.candidate_scope,
                                rollback_discovery=args.rollback_discovery, rollback_multipart=args.rollback_multipart),
                         ensure_ascii=False, indent=2))
    except (OSError, BadZipFile, RuntimeError, KeyError, TypeError, ValueError, AttributeError, OverflowError):
        parser.error('Invalid or incomplete Express or UI diagnostic evidence.')
