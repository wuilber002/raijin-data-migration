"""Check a proposed first STANDARD file against local records, without discovery."""
import argparse
from datetime import datetime, timezone
import json
import re
import sys
from types import SimpleNamespace

from fastapi import HTTPException
from sqlalchemy import select, text
from sqlalchemy.exc import SQLAlchemyError

from app.express_preparation import FirstBatch


def parse_candidate(raw):
    """Read one private JSON record, not filenames or keys on the command line."""
    def unique(pairs):
        fields = dict(pairs)
        if len(fields) != len(pairs):
            raise ValueError('Repeated field')
        return fields

    data = json.loads(raw.decode('utf-8'), object_pairs_hook=unique)
    numbers = {'project_id', 'source_id', 'size_bytes'}
    strings = {'bucket', 'prefix_uri', 'key', 'storage_class', 'etag', 'last_modified',
               'destination_bucket', 'destination_prefix'}
    if (not isinstance(data, dict) or data.keys() != numbers | strings
            or any(type(data[k]) is not int or not 0 < data[k] < 2**63 for k in numbers)
            or any(not isinstance(data[k], str) or '\0' in data[k] or
                   (k != 'destination_prefix' and not data[k].strip()) for k in strings)
            or len(data['key'].encode()) > 1024 or data['storage_class'] != 'STANDARD'):
        raise ValueError('Invalid candidate')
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


def inspect_candidate(session, candidate, expected=None):
    """No ownership, approval or remote observations are created here."""
    from app import express_priority, incremental_pipeline as inc, main, maintenance, wave_configurations
    from app.import_pipeline_pool import TERMINAL_WAVES

    def report(reason, **extra):
        return dict(reason=reason, local_checks_passed=reason in ('NEW', 'AVAILABLE'),
                    preparation_authorized=False, pilot_authorized=False,
                    project_id=candidate.project_id, source_id=candidate.source_id,
                    size_bytes=candidate.size_bytes, **extra)

    if (express_priority.PILOT_ENABLED or express_priority.PILOT_OPERATOR_APPROVED
            or express_priority.APPROVED_BATCH is not None or express_priority.PREPARATION_OPERATOR_APPROVED
            or express_priority.PREPARATION_SCOPE is not None):
        return report('NOT_OBSERVER_BUILD')
    if session.scalar(select(maintenance.control.c.active).where(maintenance.control.c.id == 1)) is not False:
        return report('MAINTENANCE_OR_UNKNOWN')
    source = session.get(main.Source, candidate.source_id)
    if (not source or source.migration_project_id != candidate.project_id
            or source.s3_bucket != candidate.bucket):
        return report('SOURCE_MISMATCH')
    try:
        config_request = inc.Configuration(incremental=True, prefix_uri=candidate.prefix_uri,
            storage_class=candidate.storage_class, pipeline_priority=0, max_bytes=candidate.size_bytes,
            size_unit='TB', destination_bucket=candidate.destination_bucket,
            destination_prefix=candidate.destination_prefix)
        prefix = inc.validate_route(session, source, config_request)
    except HTTPException:
        return report('ROUTE_OR_SOURCE_UNAVAILABLE')
    try:
        scope = FirstBatch(project_id=candidate.project_id, source_id=source.id, bucket=source.s3_bucket,
            region=source.aws_region, connection_id=source.aws_connection_id,
            region_id=source.aws_connection_region_id, endpoint=source.aws_endpoint_snapshot_json,
            destination=candidate.destination_bucket, route=candidate.destination_prefix,
            prefix=prefix, key=candidate.key, size=candidate.size_bytes, etag=candidate.etag,
            modified=candidate.last_modified)
        main.resolve_destination_object_key(source, scope.key)
    except ValueError:
        return report('OUTSIDE_FIRST_FILE_SCOPE')
    if expected is not None and expected != scope.request_id:
        return report('CANDIDATE_CHANGED')
    if source.status in ('DISCOVERING', 'DISCOVERY_QUEUED'):
        return report('DISCOVERY_BUSY')
    if session.get(main.RuntimeSettings, 1) is None:
        return report('SETTINGS_UNAVAILABLE')
    if main.continuous_transfer_drain_requested(session, source.id):
        return report('TRANSFER_DRAIN')
    # Require an isolated source for the first rehearsal, even when the
    # general scheduler might let an existing import yield a spare slot.
    for model, predicate, reason in (
        (main.DiscoveryJob, main.DiscoveryJob.state.in_(('READY', 'RUNNING', 'PAUSED')), 'DISCOVERY_BUSY'),
        (main.DynamicPipelineRun, main.DynamicPipelineRun.status.not_in(wave_configurations.TERMINAL), 'PIPELINE_BUSY'),
        (main.Wave, main.Wave.status.not_in(TERMINAL_WAVES), 'WAVE_BUSY'),
    ):
        if session.scalar(select(model.id).where(model.source_id == source.id, predicate).limit(1)) is not None:
            return report(reason)
    config = main.WaveCreationConfiguration
    configs = session.scalars(select(config.parameters_json).where(
        config.source_id == source.id, config.mode == inc.MODE).limit(101)).all()
    if len(configs) > 100:
        return report('CONFIGURATION_LIMIT')
    for raw in configs:
        prior = json.loads(raw)['approved_prefix']
        if prefix.startswith(prior) or prior.startswith(prefix):
            return report('EXISTING_INCREMENTAL_SCOPE')
    obj = main.ObjectRecord
    matches = session.scalars(select(obj).where(obj.source_id == source.id,
        obj.object_key == scope.key).limit(2)).all()
    if len(matches) > 1:
        return report('REVIEW_REVISION')
    reserved, parts = inc._prior_work(session, [record.id for record in matches])
    row = SimpleNamespace(object_key=scope.key, size_bytes=scope.size,
                          etag=scope.etag, last_modified=scope.modified)
    state = inc._classify(main, source, row, matches[0] if matches else None, reserved, parts)
    if state not in ('NEW', 'AVAILABLE'):
        return report(state)
    return report(state, candidate_fingerprint=scope.request_id)


def run():
    from app import main
    from app.express_pilot_scope import bound_pilot_reads
    from app.runtime_context import RAIJIN_BUILD_REVISION, boot_identity

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--expected-fingerprint', help='Compare with a previous local first-file check.')
    expected = parser.parse_args().expected_fingerprint
    try:
        if expected is not None and not re.fullmatch('[0-9a-f]{64}', expected):
            raise ValueError('Invalid fingerprint')
        raw = sys.stdin.buffer.read(16385)
        if len(raw) > 16384:
            raise ValueError('Input too large')
        candidate = parse_candidate(raw)
    except (ValueError, OverflowError, RecursionError):
        parser.exit(2, 'Invalid first-file JSON or fingerprint. No check was performed.\n')
    try:
        with main.SessionLocal() as session:
            session.execute(text('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY'))
            bound_pilot_reads(session)
            captured_at = session.scalar(text('SELECT statement_timestamp()'))
            report = inspect_candidate(session, candidate, expected)
            report.update(build_revision=RAIJIN_BUILD_REVISION, boot_id=boot_identity(),
                          captured_at=captured_at.isoformat())
    except (SQLAlchemyError, HTTPException, LookupError, ValueError, TypeError, AttributeError, RecursionError):
        parser.exit(2, 'First-file inspection unavailable. No preparation was authorized.\n')
    print(json.dumps(report))
    return 0 if report['local_checks_passed'] else 1


if __name__ == '__main__':
    raise SystemExit(run())
