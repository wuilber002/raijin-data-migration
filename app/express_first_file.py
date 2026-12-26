"""Check a proposed first STANDARD file against local records, without discovery."""
import argparse
from datetime import datetime, timezone
import json
import re
import sys
from types import SimpleNamespace

from fastapi import HTTPException
from sqlalchemy import literal, select, text
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.orm import defer

from app.express_preparation import FirstBatch, destination_conflict, source_hold
from app.express_sample_contract import unique_fields


def parse_candidate(raw, *, inventory_only=False):
    """Read one private JSON record, not filenames or keys on the command line."""
    data = json.loads(raw.decode('utf-8'), object_pairs_hook=unique_fields)
    numbers = {'project_id', 'source_id'}
    strings = {'bucket', 'prefix_uri', 'key', 'destination_bucket', 'destination_prefix'}
    if not inventory_only:
        numbers.add('size_bytes')
        strings.update(('storage_class', 'etag', 'last_modified'))
    if (not isinstance(data, dict) or data.keys() != numbers | strings
            or any(type(data[k]) is not int or not 0 < data[k] < 2**63 for k in numbers)
            or any(not isinstance(data[k], str) or '\0' in data[k] or
                   (k != 'destination_prefix' and not data[k].strip()) for k in strings)
            or len(data['key'].encode()) > 1024):
        raise ValueError('Invalid candidate')
    if inventory_only:
        return SimpleNamespace(**data)
    if data['storage_class'] != 'STANDARD':
        raise ValueError('Invalid storage class')
    timestamp = data['last_modified']
    if not re.fullmatch(r'[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}'
                        r'(?:\.[0-9]{1,6})?(?:Z|[+-][0-9]{2}:[0-9]{2})', timestamp):
        raise ValueError('Expected a timestamp with a time zone')
    modified = datetime.fromisoformat(timestamp.replace('Z', '+00:00'))
    if modified.utcoffset() is None:
        raise ValueError('Missing time zone')
    data['last_modified'] = modified.astimezone(timezone.utc)
    data['etag'] = data['etag'].strip('"')
    if not data['etag'].strip() or len(data['etag']) > 128:
        raise ValueError('Invalid ETag')
    return SimpleNamespace(**data)


def first_batch(source, candidate, prefix):
    return FirstBatch(project_id=candidate.project_id, source_id=source.id, bucket=source.s3_bucket,
        region=source.aws_region, connection_id=source.aws_connection_id,
        region_id=source.aws_connection_region_id, endpoint=source.aws_endpoint_snapshot_json,
        destination=candidate.destination_bucket, route=candidate.destination_prefix,
        prefix=prefix, key=candidate.key, size=candidate.size_bytes, etag=candidate.etag,
        modified=candidate.last_modified)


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
        if (not record.last_modified or not record.etag or not record.etag.strip('"').strip()
                or record.storage_class != 'STANDARD' or not record.is_current_revision):
            return report('REVIEW_REVISION')
        candidate = SimpleNamespace(**vars(candidate), size_bytes=record.size_bytes,
            etag=record.etag.strip('"'), last_modified=main.utc_timestamp(record.last_modified).astimezone(timezone.utc))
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


def run():
    from app import main
    from app.express_pilot_scope import bound_pilot_reads
    from app.runtime_context import RAIJIN_BUILD_REVISION, boot_identity

    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument('--expected-fingerprint', help='Compare with a previous local first-file check.')
    mode.add_argument('--inventory-only', action='store_true',
                      help='Look up one exact key locally. The result is not a candidate report.')
    args = parser.parse_args()
    expected = args.expected_fingerprint
    try:
        if expected is not None and not re.fullmatch('[0-9a-f]{64}', expected):
            raise ValueError('Invalid fingerprint')
        raw = sys.stdin.buffer.read(16385)
        if len(raw) > 16384:
            raise ValueError('Input too large')
        candidate = parse_candidate(raw, inventory_only=args.inventory_only)
    except (ValueError, OverflowError, RecursionError):
        parser.exit(2, 'Invalid first-file JSON or fingerprint. No check was performed.\n')
    try:
        with main.SessionLocal() as session:
            session.execute(text('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY'))
            bound_pilot_reads(session)
            captured_at = session.scalar(text('SELECT statement_timestamp()'))
            report = inspect_candidate(session, candidate, expected, inventory_only=args.inventory_only)
            report.update(build_revision=RAIJIN_BUILD_REVISION, boot_id=boot_identity(),
                          captured_at=captured_at.isoformat())
    except (SQLAlchemyError, HTTPException, LookupError, ValueError, TypeError, AttributeError, RecursionError):
        parser.exit(2, 'First-file inspection unavailable. No preparation was authorized.\n')
    print(json.dumps(report))
    if args.inventory_only:
        return 0 if report['reason'] == 'INVENTORY_MATCH' else 1
    return 0 if report['local_checks_passed'] else 1


if __name__ == '__main__':
    raise SystemExit(run())
