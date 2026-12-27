"""Check a proposed first STANDARD file against local records, without discovery."""
import argparse
from dataclasses import dataclass
from datetime import datetime, timezone
import json
import re
import sys
from types import SimpleNamespace
from urllib.parse import quote

from fastapi import HTTPException
from sqlalchemy import literal, select, text
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.orm import defer

from app.express_preparation import FirstBatch, destination_conflict, source_etag, source_hold
from app.express_sample_contract import unique_fields
from app.raiju_multipart import DIRECT_SHA_LIMIT


class InventoryHold(ValueError):
    """Only fixed reason codes may leave the private inventory lookup."""

    def report(self):
        return dict(reason=str(self), local_checks_passed=False,
                    preparation_authorized=False, pilot_authorized=False)


@dataclass(frozen=True, repr=False)
class InventoryFile:
    source_id: int
    key: str

    def __post_init__(self):
        if (type(self.source_id) is not int or not 0 < self.source_id < 2**63
                or not isinstance(self.key, str) or not self.key or len(self.key.encode()) > 1024
                or self.key.startswith('/') or self.key.lower().startswith('s3://')
                or '/' not in self.key or self.key.endswith('/') or any(ord(c) < 32 for c in self.key)):
            raise ValueError('Invalid inventory file')

    def proposal(self, session):
        """Resolve one literal key. Never use a prefix, a live listing or a client-supplied route."""
        from app import main
        source = session.get(main.Source, self.source_id)
        if not source or not source.migration_project_id or not source.destination_bucket:
            raise InventoryHold('ROUTE_OR_SOURCE_UNAVAILABLE')
        obj = main.ObjectRecord
        rows = session.execute(select(obj.size_bytes, obj.etag, obj.storage_class,
            obj.last_modified, obj.is_current_revision, obj.archive_status).where(
                obj.source_id == self.source_id, obj.object_key == self.key).limit(2)).all()
        if not rows:
            raise InventoryHold('NOT_IN_INVENTORY')
        row = rows[0]
        if len(rows) != 1 or not row.is_current_revision or not source_etag(row.etag) or not row.last_modified:
            raise InventoryHold('REVIEW_REVISION')
        if (row.storage_class != 'STANDARD' or row.archive_status is not None
                or not DIRECT_SHA_LIMIT < row.size_bytes <= 10 * 1024**4):
            raise InventoryHold('OUTSIDE_FIRST_FILE_SCOPE')
        return json.dumps(dict(selection='EXACT_KEY', project_id=source.migration_project_id,
            source_id=self.source_id, bucket=source.s3_bucket, key=self.key,
            destination_bucket=source.destination_bucket, destination_prefix=source.destination_prefix,
            storage_class=row.storage_class, size_bytes=row.size_bytes, etag=row.etag,
            last_modified=main.utc_timestamp(row.last_modified).isoformat()), ensure_ascii=False)


def parse_candidate(raw, *, inventory_only=False):
    """Read one private JSON record, not filenames or keys on the command line."""
    data = json.loads(raw.decode('utf-8'), object_pairs_hook=unique_fields)
    if not isinstance(data, dict):
        raise ValueError('Invalid candidate')
    selection = data.pop('selection', 'PREFIX')
    if selection not in ('PREFIX', 'EXACT_KEY'):
        raise ValueError('Invalid selection')
    if selection == 'EXACT_KEY' and 'prefix_uri' not in data and isinstance(data.get('key'), str):
        # The parent is a routing boundary only. The key itself is never URL-decoded.
        parent = data['key'].rpartition('/')[0] + '/'
        data['prefix_uri'] = f"s3://{data.get('bucket')}/{quote(parent)}"
    numbers = {'project_id', 'source_id'}
    strings = {'bucket', 'prefix_uri', 'key', 'destination_bucket', 'destination_prefix'}
    if not inventory_only:
        numbers.add('size_bytes')
        strings.update(('storage_class', 'etag', 'last_modified'))
    if (data.keys() != numbers | strings
            or any(type(data[k]) is not int or not 0 < data[k] < 2**63 for k in numbers)
            or any(not isinstance(data[k], str) or '\0' in data[k] or
                   (k != 'destination_prefix' and not data[k].strip()) for k in strings)
            or len(data['key'].encode()) > 1024):
        raise ValueError('Invalid candidate')
    data['selection'] = selection
    if inventory_only:
        return SimpleNamespace(**data)
    if data['storage_class'] != 'STANDARD':
        raise ValueError('Invalid storage class')
    timestamp = data['last_modified']
    if not re.fullmatch(r'[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}'
                        r'(?:\.[0-9]{1,6})?(?:Z|[+-](?:[01][0-9]|2[0-3]):[0-5][0-9])', timestamp):
        raise ValueError('Expected a timestamp with a time zone')
    modified = datetime.fromisoformat(timestamp.replace('Z', '+00:00'))
    if modified.utcoffset() is None:
        raise ValueError('Missing time zone')
    data['last_modified'] = modified.astimezone(timezone.utc)
    data['etag'] = source_etag(data['etag'])
    if not data['etag']:
        raise ValueError('Invalid ETag')
    return SimpleNamespace(**data)


def first_batch(source, candidate, prefix):
    return FirstBatch(project_id=candidate.project_id, source_id=source.id, bucket=source.s3_bucket,
        region=source.aws_region, connection_id=source.aws_connection_id,
        region_id=source.aws_connection_region_id, endpoint=source.aws_endpoint_snapshot_json,
        destination=candidate.destination_bucket, route=candidate.destination_prefix,
        prefix=prefix, key=candidate.key, size=candidate.size_bytes, etag=candidate.etag,
        modified=candidate.last_modified, selection=candidate.selection)


def inspect_candidate(session, candidate, expected=None, *, inventory_only=False, operational=False,
                      resume_configuration=None, resume_job=None):
    """No ownership, approval or remote observations are created here."""
    from app import express_priority, incremental_pipeline as inc, main, maintenance

    def report(reason, *, size_bytes=None, **extra):
        return dict(reason=reason, local_checks_passed=not inventory_only and reason in ('NEW', 'AVAILABLE'),
                    preparation_authorized=False, pilot_authorized=False,
                    project_id=candidate.project_id, source_id=candidate.source_id,
                    size_bytes=size_bytes if inventory_only else candidate.size_bytes, **extra)

    if not (express_priority.operational_build() if operational else express_priority.observer_build()):
        return report('NOT_OBSERVER_BUILD')
    if session.scalar(select(maintenance.control.c.active).where(maintenance.control.c.id == 1)) is not False:
        return report('MAINTENANCE_OR_UNKNOWN')
    source = session.get(main.Source, candidate.source_id)
    if (not source or source.migration_project_id != candidate.project_id
            or source.s3_bucket != candidate.bucket):
        return report('SOURCE_MISMATCH')
    try:
        # Route validation needs a valid cap, not an estimate of an unknown file.
        config_request = inc.Configuration(incremental=True, prefix_uri=candidate.prefix_uri,
            storage_class='STANDARD' if inventory_only else candidate.storage_class, pipeline_priority=0,
            max_bytes=10 * 1024**4 if inventory_only else candidate.size_bytes,
            size_unit='TB', destination_bucket=candidate.destination_bucket,
            destination_prefix=candidate.destination_prefix)
        prefix = inc.validate_route(session, source, config_request)
    except HTTPException:
        return report('ROUTE_OR_SOURCE_UNAVAILABLE')
    if not candidate.key.startswith(prefix) or candidate.key == prefix:
        return report('OUTSIDE_FIRST_FILE_SCOPE')

    try:
        destination = main.resolve_destination_object_key(source, candidate.key)
    except ValueError:
        return report('OUTSIDE_FIRST_FILE_SCOPE')

    def exact_matches():
        # Keep the conflict result even when the proposed S3 key is new.
        obj = main.ObjectRecord
        conflict = destination_conflict(source.id, candidate.key, destination)
        rows = session.execute(select(obj, conflict).select_from(select(literal(1)).subquery())
            .outerjoin(obj, (obj.source_id == source.id) & (obj.object_key == candidate.key))
            .options(defer(obj.metadata_json, raiseload=True), defer(obj.tags_json, raiseload=True))
            .limit(2)).all()
        return [record for record, _ in rows if record is not None], rows[0][1]

    if inventory_only:
        matches, conflict = exact_matches()
        if conflict:
            return report('DESTINATION_CONFLICT')
        if not matches:
            return report('NOT_IN_INVENTORY')
        if len(matches) > 1:
            return report('REVIEW_REVISION')
        record = matches[0]
        tag = source_etag(record.etag)
        if (not record.last_modified or not tag
                or record.storage_class != 'STANDARD' or not record.is_current_revision):
            return report('REVIEW_REVISION')
        candidate = SimpleNamespace(**vars(candidate), size_bytes=record.size_bytes,
            etag=tag, last_modified=main.utc_timestamp(record.last_modified).astimezone(timezone.utc))
    try:
        scope = first_batch(source, candidate, prefix)
    except ValueError:
        return report('OUTSIDE_FIRST_FILE_SCOPE')
    if expected is not None and expected != scope.request_id:
        return report('CANDIDATE_CHANGED')
    hold = source_hold(session, source, own_job_id=resume_job if operational else None)
    if hold:
        return report(hold)
    config = main.WaveCreationConfiguration
    configs = session.execute(select(config.id, config.parameters_json).where(
        config.source_id == source.id, config.mode == inc.MODE).limit(101)).all()
    if len(configs) > 100:
        return report('CONFIGURATION_LIMIT')
    for config_id, raw in configs:
        prior = json.loads(raw)['approved_prefix']
        if operational and config_id == resume_configuration and prefix == prior:
            continue
        if prefix.startswith(prior) or prior.startswith(prefix):
            return report('EXISTING_INCREMENTAL_SCOPE')
    if not inventory_only:
        matches, conflict = exact_matches()
        if conflict:
            return report('DESTINATION_CONFLICT')
        if len(matches) > 1:
            return report('REVIEW_REVISION')
    reserved, parts = inc._prior_work(session, [record.id for record in matches])
    row = SimpleNamespace(object_key=scope.key, size_bytes=scope.size,
                          etag=scope.etag, last_modified=scope.modified)
    state = inc._classify(main, source, row, matches[0] if matches else None, reserved, parts)
    if state not in ('NEW', 'AVAILABLE'):
        return report(state)
    if inventory_only:
        return report('INVENTORY_MATCH', size_bytes=scope.size, inventory_fingerprint=scope.request_id)
    return report(state, candidate_fingerprint=scope.request_id)


def _snapshot(candidate, expected, *, inventory_only=False, observe=False):
    from app import main
    from app.express_pilot_scope import bound_pilot_reads
    from app import express_grant_observation as controls, runtime_context

    # Each edge is a separate read-only snapshot. Never hold an inventory
    # transaction, connection or lock through the observation interval.
    with main.SessionLocal() as session:
        session.execute(text('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY'))
        bound_pilot_reads(session)
        captured_at = session.scalar(text('SELECT statement_timestamp()'))
        try:
            if isinstance(candidate, InventoryFile):
                candidate = parse_candidate(candidate.proposal(session).encode())
            report = inspect_candidate(session, candidate, expected, inventory_only=inventory_only)
        except InventoryHold as hold:
            report = hold.report()
        report.update(build_revision=runtime_context.RAIJIN_BUILD_REVISION, boot_id=runtime_context.boot_identity(),
                      captured_at=captured_at.isoformat())
        if observe and report['local_checks_passed']:
            grants = controls.snapshot(session.connection())
            controls.require_inactive(grants)
            report['grants'] = grants
        return report


def _observe(candidate, before):
    from app import express_shadow as shadow, main

    size, tag = shadow.candidate_identity(before)
    report = shadow.collect(main.engine, 121, 5, explain=True, candidate_bytes=size, bound=True)
    after = _snapshot(candidate, before['candidate_fingerprint'], observe=True)
    if not after['local_checks_passed']:
        return None
    # NEW and AVAILABLE can have identical fingerprints. An intervening
    # change of local ownership still needs an independent review.
    if (before['reason'] != after['reason']
            or shadow.candidate_identity(after) != (size, tag)
            or any(before[k] != report[k] or before[k] != after[k] for k in ('boot_id', 'build_revision'))
            or before['grants'] != after['grants']
            or report['express_grants'] != dict(start=before['grants'], end=after['grants'])
            or not (datetime.fromisoformat(before['captured_at']) <= datetime.fromisoformat(report['start'])
                    <= datetime.fromisoformat(report['end']) <= datetime.fromisoformat(after['captured_at']))):
        return None
    report['diagnostics']['candidate_file'].update(observation_tag=tag,
        local_review=dict(state=before['reason'], before=before['captured_at'], after=after['captured_at']))
    return report


def run():
    from app.express_grant_observation import GrantConflict

    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument('--expected-fingerprint', help='Compare with a previous local first-file check.')
    mode.add_argument('--inventory-only', action='store_true',
                      help='Look up one exact key locally. The result is not a candidate report.')
    parser.add_argument('--source-id', type=int,
                        help='Read a single literal inventory key from standard input instead of JSON.')
    parser.add_argument('--observe', action='store_true',
                        help='Check the proposal before and after a ten-minute read-only observation.')
    args = parser.parse_args()
    if args.inventory_only and (args.observe or args.source_id is not None):
        parser.error('Inventory-only mode requires a JSON locator without observation.')
    expected = args.expected_fingerprint
    try:
        if expected is not None and not re.fullmatch('[0-9a-f]{64}', expected):
            raise ValueError('Invalid fingerprint')
        raw = sys.stdin.buffer.read(16385)
        if len(raw) > 16384:
            raise ValueError('Input too large')
        if args.source_id is not None:
            candidate = InventoryFile(args.source_id, raw.decode('utf-8').removesuffix('\n'))
        else:
            candidate = parse_candidate(raw, inventory_only=args.inventory_only)
    except (ValueError, OverflowError, RecursionError):
        parser.exit(2, 'Invalid first-file input or fingerprint. No check was performed.\n')
    try:
        report = _snapshot(candidate, expected, inventory_only=args.inventory_only, observe=args.observe)
        if args.observe:
            if not report['local_checks_passed']:
                print('First-file check failed. Review the proposal before observing.', file=sys.stderr)
                return 1
            observed = _observe(candidate, report)
            if observed is None:
                print('First-file evidence changed. Review the proposal and repeat the observation.', file=sys.stderr)
                return 1
            print(json.dumps(observed, allow_nan=False))
            return 0
    except (SQLAlchemyError, HTTPException, LookupError, ValueError, TypeError, AttributeError, RecursionError,
            GrantConflict, OSError, OverflowError):
        parser.exit(2, 'First-file inspection unavailable. No preparation was authorized.\n')
    print(json.dumps(report))
    if args.inventory_only:
        return 0 if report['reason'] == 'INVENTORY_MATCH' else 1
    return 0 if report['local_checks_passed'] else 1


if __name__ == '__main__':
    raise SystemExit(run())
