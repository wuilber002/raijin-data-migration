"""Compare two offline Express rollback captures; never authorize resumption."""
import argparse
import csv
import io
import json
import re
from datetime import datetime

COUNTS = ('discovery_attempts', 'checkpoint_pages_completed', 'checkpoint_objects_observed',
          'checkpoint_bytes_observed', 'waves', 'operator_pauses')
TEXT = ('state', 'discovery_state')
FINGERPRINTS = ('configuration_scope_fingerprint', 'wave_membership_fingerprint',
                'queue_membership_fingerprint', 'multipart_uploads_fingerprint',
                'schema_lineage_fingerprint', 'discovery_scope_fingerprint', 'authorization_fingerprint',
                'owner_holds_fingerprint', 'global_drain_fingerprint')
PARKED_STATES = ('AVAILABLE', 'READY', 'MULTIPART_RESUME', 'RETRY_WAIT')
EVIDENCE_FORMAT = 15


class CaptureFormatError(ValueError):
    pass


def digest(value):
    if not isinstance(value, str) or not re.fullmatch(r'[0-9a-f]{64}', value):
        raise ValueError('Missing or invalid fingerprint')
    return value


def count(value):
    if not isinstance(value, str) or not re.fullmatch(r'[0-9]{1,30}', value):
        raise ValueError('Missing or invalid counter')
    return int(value)


def load(path):
    with open(path, 'rb') as handle:
        raw = handle.read(65537)
    if len(raw) > 65536:
        raise ValueError('Oversized capture')
    reader = csv.DictReader(io.StringIO(raw.decode('utf-8'), newline=''), strict=True)
    fields = reader.fieldnames or []
    if len(fields) != len(set(fields)):
        raise ValueError('Duplicated columns')
    row = next(reader)
    if next(reader, None) is not None or None in row or None in row.values():
        raise ValueError('Expected one complete capture row')
    return row


def inspect(row, *, after=False):
    at = datetime.fromisoformat(row['captured_at'])
    if at.utcoffset() is None:
        raise ValueError('Capture has no timezone')
    job, requested = count(row['job_id']), count(row['requested_job_id'])
    if not job or job != requested:
        raise ValueError('Capture does not identify the requested batch')
    if any(row[key] != expected for key, expected in (
        ('truncated', 'f'), ('maintenance_active', 't'), ('maintenance_workers_held', 't'),
        ('active_discovery_lease', 'f'), ('active_transfer_leases', '0'),
        ('non_p0_waves', '0'), ('aws_restore_evidence', 'f'),
    )):
        raise ValueError('Capture is truncated, not quiescent, or has unexpected restore evidence')
    if row.get('run_ownership_verified') != 't':
        raise ValueError('Pipeline run ownership could not be verified')
    if row['maintenance_state'] != ('PAUSED_AFTER_UPDATE' if after else 'QUIESCENT'):
        raise ValueError('Unexpected maintenance phase')
    if after and row['expected_update_succeeded'] != 't':
        raise ValueError('Successful installation of the target revision is not recorded')
    execution = row['maintenance_execution_id']
    if not re.fullmatch(r'[0-9a-f]{32}', execution):
        raise ValueError('Missing maintenance execution')
    target = row['maintenance_target_revision']
    if not re.fullmatch(r'[0-9a-f]{40}', target):
        raise ValueError('Missing maintenance target revision')
    worker_revision = row['worker_revision']
    if not re.fullmatch(r'[0-9a-f]{40}', worker_revision) or (after and worker_revision != target):
        raise ValueError('Missing or inconsistent worker revision')
    revision = count(row['revision'])
    if not revision or revision != count(row['current_configuration_revision']):
        raise ValueError('Configuration revision does not match the batch')
    state = {field: count(row[field]) for field in (
        *COUNTS, 'configuration_id', 'generation', 'revision', 'schema_revision')}
    if state['schema_revision'] < 171:
        raise ValueError('Rollback evidence requires schema 171 or later')
    if state['operator_pauses'] > state['waves']:
        raise ValueError('Operator pause count exceeds wave count')
    if row.get('preparation_off') != 't' or row.get('dispatch_off') != 't':
        raise ValueError('Unrevoked or unknown Express authorization')
    for field in TEXT:
        if not row[field]:
            raise ValueError('Missing state')
        state[field] = row[field]
    for field in FINGERPRINTS:
        state[field] = digest(row[field])
    if row['has_cursor'] == 't':
        state['cursor_fingerprint'] = digest(row['cursor_fingerprint'])
    elif row['has_cursor'] == 'f' and not row['cursor_fingerprint']:
        state['cursor_fingerprint'] = None
    else:
        raise ValueError('Inconsistent cursor evidence')
    queue = json.loads(row['queue'])
    if not isinstance(queue, dict):
        raise ValueError('Missing queue metrics')
    for metrics in queue.values():
        if not isinstance(metrics, dict) or set(metrics) != {
                'items', 'bytes', 'attempts', 'checkpoints', 'transfer_stamps'}:
            raise ValueError('Missing queue counters')
        if any(type(value) is not int or value < 0 for value in metrics.values()):
            raise ValueError('Invalid queue counters')
        if max(metrics['checkpoints'], metrics['transfer_stamps']) > metrics['items']:
            raise ValueError('Queue evidence exceeds item count')
    state['queue'] = queue
    fence = json.loads(row['express_lane_fence'])
    if (not isinstance(fence, dict) or set(fence) != {
            'reserved', 'in_batch', 'commit_intent', 'part_requests', 'fingerprint'}
            or any(type(fence[key]) is not bool for key in ('reserved', 'in_batch', 'commit_intent'))
            or type(fence['part_requests']) is not int or not 0 <= fence['part_requests'] <= 4
            or (not fence['reserved'] and (fence['in_batch'] or fence['commit_intent'] or fence['part_requests']))):
        raise ValueError('Invalid Express reservation evidence')
    digest(fence['fingerprint'])
    state['express_lane_fence'] = fence
    creates = json.loads(row['unconfirmed_creates'])
    if (not isinstance(creates, dict) or set(creates) != {'items', 'fingerprint'}
            or type(creates['items']) is not int or not 0 <= creates['items'] <= 10000):
        raise ValueError('Invalid unconfirmed creation evidence')
    state['unconfirmed_creates'] = (creates['items'], digest(creates['fingerprint']))
    members = json.loads(row['import_membership'])
    if (not isinstance(members, dict) or set(members) != {'items', 'fingerprint'}
            or type(members['items']) is not int or not 0 <= members['items'] <= 10000):
        raise ValueError('Invalid import membership evidence')
    state['import_membership'] = members['items'], digest(members['fingerprint'])
    preparation = json.loads(row['sei_preparation'])
    if (not isinstance(preparation, dict) or set(preparation) != {'tasks', 'receipts', 'fingerprint'}
            or type(preparation['tasks']) is not int or type(preparation['receipts']) is not int
            or not 0 <= preparation['receipts'] <= preparation['tasks'] <= 1024):
        raise ValueError('Invalid preparation evidence')
    state['sei_preparation'] = preparation['tasks'], preparation['receipts'], digest(preparation['fingerprint'])
    for field, metric, fingerprint in (('decision_history', 'records', 'fingerprint'),
                                       ('multipart_parts', 'parts', 'parts_fingerprint'),
                                       ('staged_discovery', 'items', 'fingerprint')):
        evidence = json.loads(row[field])
        if (type(evidence[metric]) is not int or evidence[metric] < 0
                or (field == 'staged_discovery' and evidence[metric] > 10000)):
            raise ValueError('Invalid history or part count')
        state[field] = (evidence[metric], digest(evidence[fingerprint]))
        if field == 'multipart_parts':
            parked = evidence['parked_parts']
            parked_uploads = sum(queue.get(key, {}).get('checkpoints', 0) for key in PARKED_STATES)
            if (type(parked) is not int or not 0 <= parked <= evidence[metric] <= 20000
                    or (parked and not parked_uploads)):
                raise ValueError('Invalid parked part count')
            state['parked_parts'] = parked
    return at, job, (execution, target), state


def compare(before, after, *, require_checkpoint=False, require_unconfirmed_create=False,
            require_staged_discovery=False, include_execution=False):
    first, second = load(before), load(after)
    if any(row.get('evidence_format') != str(EVIDENCE_FORMAT) for row in (first, second)):
        raise CaptureFormatError('Use the same supported rollback capture format for both files')
    start, job, execution, original = inspect(first)
    end, compared_job, compared_execution, current = inspect(second, after=True)
    if (end <= start or job != compared_job or execution != compared_execution
            or original['generation'] != current['generation']):
        raise ValueError('Expected chronological captures of the same batch and maintenance execution')
    changed = sorted(key for key in original if original[key] != current[key])
    # A matching empty batch is valid evidence for the fields it contains,
    # but cannot demonstrate retention of work that was never there.
    queue = original['queue']
    coverage = dict(
        operator_wave_pause=original['operator_pauses'] > 0,
        # LISTED reuses the cursor for the last reconciled key, not an S3
        # continuation token. It cannot prove an interrupted listing.
        discovery_cursor=original['cursor_fingerprint'] is not None and original['state'] == 'LISTING',
        staged_discovery=original['staged_discovery'][0] > 0,
        import_membership=original['import_membership'][0] > 0,
        sei_receipt=original['sei_preparation'][1] > 0,
        parked_transfer=any(queue.get(state, {}).get('items', 0) for state in PARKED_STATES),
        multipart_checkpoint=any(queue.get(state, {}).get('checkpoints', 0) for state in PARKED_STATES),
        normalized_multipart_parts=original['multipart_parts'][0] > 0,
        dispatch_history=original['decision_history'][0] > 0,
        completed_transfer_stamps=queue.get('TRANSFERRED', {}).get('transfer_stamps', 0) > 0,
        express_reservation=original['express_lane_fence']['reserved'],
        express_reservation_in_batch=original['express_lane_fence']['in_batch'],
        express_commit_intent=original['express_lane_fence']['commit_intent'],
        express_part_requests=original['express_lane_fence']['part_requests'] > 0,
        unconfirmed_multipart_creation=original['unconfirmed_creates'][0] > 0,
    )
    report = dict(job_id=job, evidence_format=EVIDENCE_FORMAT, evidence_matches=not changed, changed_fields=changed,
                  target_revision=execution[1],
                  baseline_coverage=coverage, resume_authorized=False)
    if include_execution:
        # Private pairing metadata, never part of the CLI or pilot report.
        fence = original['express_lane_fence']
        report['_maintenance_execution'] = dict(
            identifier=execution[0], before=start, after=end, job=job,
            baseline_revision=first['worker_revision'], target_revision=execution[1],
            generation=original['generation'], schema=original['schema_revision'],
            lineage=original['schema_lineage_fingerprint'],
            authorization=original['authorization_fingerprint'],
            global_drain=original['global_drain_fingerprint'],
            configuration=original['configuration_id'], configuration_revision=original['revision'],
            configuration_scope=original['configuration_scope_fingerprint'],
            owner_holds=original['owner_holds_fingerprint'],
            global_fence={key: value for key, value in fence.items() if key != 'in_batch'},
            in_batch=fence['in_batch'])
    if require_checkpoint:
        report['missing_required_coverage'] = (
            [] if original['parked_parts'] and current['parked_parts'] else ['parked_multipart_parts'])
    if require_unconfirmed_create:
        missing = report.setdefault('missing_required_coverage', [])
        if not coverage['unconfirmed_multipart_creation'] or not current['unconfirmed_creates'][0]:
            missing.append('unconfirmed_multipart_creation')
    if require_staged_discovery:
        missing = report.setdefault('missing_required_coverage', [])
        if not coverage['staged_discovery'] or current['staged_discovery'][0] == 0:
            missing.append('staged_discovery')
        if not coverage['discovery_cursor'] or current['cursor_fingerprint'] is None or current['state'] != 'LISTING':
            missing.append('discovery_cursor')
    return report


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('before')
    parser.add_argument('after')
    parser.add_argument('--require-checkpoint', action='store_true',
                        help='Fail unless the baseline contains normalized parts for a parked multipart item.')
    parser.add_argument('--require-unconfirmed-create', action='store_true',
                        help='Fail unless both captures cover a baseline unconfirmed multipart creation.')
    parser.add_argument('--require-staged-discovery', action='store_true',
                        help='Fail unless both captures include staged discovery items and a saved listing cursor.')
    args = parser.parse_args()
    try:
        report = compare(args.before, args.after, require_checkpoint=args.require_checkpoint,
                         require_unconfirmed_create=args.require_unconfirmed_create,
                         require_staged_discovery=args.require_staged_discovery)
    except CaptureFormatError as exc:
        parser.error(str(exc))
    except (OSError, csv.Error, KeyError, ValueError, TypeError, StopIteration):
        parser.error('Invalid or unsafe rollback evidence; do not use it as proof of preservation.')
    print(json.dumps(report))
    raise SystemExit(1 if not report['evidence_matches'] else 3 if report.get('missing_required_coverage') else 0)
