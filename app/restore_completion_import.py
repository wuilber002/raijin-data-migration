"""Streaming Batch completion evidence; one bounded key/result packet at a time.

No intermediate commit: a truncated/failed report must not publish completion.
Reimport remains idempotent and raw provider outcomes are preserved unchanged.
"""
import csv
import io
import json
from urllib.parse import unquote

from botocore.exceptions import ClientError
from sqlalchemy import insert, select, update

PAGE = 500
MANIFEST_BYTES = 8 * 1024 * 1024


def _packet(session, attempt, source_id, rows, report_key, etag, *, pending_only=False):
    from app import main as m
    keys = {key for row in rows for key in (row[1], unquote(row[1]))}
    wanted = {(key, row[2] or '') for row in rows for key in (row[1], unquote(row[1]))}
    objects = {}
    query = select(m.ObjectRecord.id, m.ObjectRecord.object_key, m.ObjectRecord.version_id).where(
        m.ObjectRecord.source_id == source_id, m.ObjectRecord.wave_id == attempt.wave_id,
        m.ObjectRecord.restore_attempt_id == attempt.id, m.ObjectRecord.object_key.in_(keys))
    records = session.execute(query.order_by(m.ObjectRecord.id).execution_options(yield_per=PAGE))
    try:
        for identity, key, version in records:
            if (key, version or '') in wanted:
                objects[(key, version or '')] = identity
    finally:
        records.close()
    # Last row wins exactly as in the original mutable report importer.
    updates = {}
    for row in rows:
        _, key, version, status, http_status, code, message = row[:7]
        identity = objects.get((unquote(key), version or '')) or objects.get((key, version or ''))
        if identity is not None:
            updates[identity] = dict(task_status=status.upper(),
                http_status=int(http_status) if http_status.isdigit() else None,
                error_code=code or None, error_message=message or None,
                report_key=report_key, report_etag=etag)
    if not updates:
        return
    outcomes = {}
    records = session.execute(select(m.RestoreObjectResult.id, m.RestoreObjectResult.object_id,
        m.RestoreObjectResult.task_status).where(
        m.RestoreObjectResult.attempt_id == attempt.id, m.RestoreObjectResult.object_id.in_(updates))
        .order_by(m.RestoreObjectResult.id).execution_options(yield_per=PAGE))
    try:
        for identity, obj, status in records:
            outcomes.setdefault(obj, (identity, status))
    finally:
        records.close()
    changed = [dict(id=outcomes[obj][0], **values) for obj, values in updates.items()
               if obj in outcomes and (not pending_only or (outcomes[obj][1] or 'PENDING').upper() == 'PENDING')]
    if changed:
        session.bulk_update_mappings(m.RestoreObjectResult, changed)
    new = [dict(attempt_id=attempt.id, object_id=obj, **values) for obj, values in updates.items() if obj not in outcomes]
    if new and not pending_only:
        session.execute(insert(m.RestoreObjectResult), new)


def import_report(session, s3, operation, attempt, *, checkpoint=None, before_cloud=None, pending_only=False,
                  conditional=False):
    from app import main as m
    prefix = f"{operation['control_prefix'].rstrip('/')}/reports/wave-{attempt.wave_id}/attempt-{attempt.id}/"
    metrics = dict(list_requests=0, get_requests=0)
    # Recovery must re-read the exact manifest that was already imported.
    manifest_key = attempt.report_manifest_key if pending_only else None
    pages = (iter(s3.get_paginator('list_objects_v2').paginate(Bucket=operation['control_bucket'], Prefix=prefix))
             if not manifest_key else iter(()))
    while not manifest_key:
        if before_cloud:
            before_cloud()
        try:
            page = next(pages)
        except StopIteration:
            break
        metrics['list_requests'] += 1
        manifest_key = next((entry['Key'] for entry in page.get('Contents', []) if entry['Key'].endswith('manifest.json')), None)
        if manifest_key:
            break
    if not manifest_key:
        return False, metrics
    if before_cloud:
        before_cloud()
    metrics['get_requests'] += 1
    arguments = dict(Bucket=operation['control_bucket'], Key=manifest_key)
    # The first manual resume still inspects the original report's CSVs.
    if pending_only and conditional and attempt.report_manifest_etag:
        arguments['IfNoneMatch'] = '"' + attempt.report_manifest_etag.strip('"') + '"'
    try:
        response = s3.get_object(**arguments)
    except ClientError as error:
        if ('IfNoneMatch' in arguments
                and error.response.get('ResponseMetadata', {}).get('HTTPStatusCode') == 304):
            return True, metrics
        raise
    body = response['Body']
    try:
        raw = body.read(MANIFEST_BYTES+1)
    finally:
        body.close()
    if len(raw)>MANIFEST_BYTES:
        raise ValueError('Batch completion manifest exceeds bounded contract')
    manifest = json.loads(raw.decode('utf-8'))
    source_id = session.scalar(select(m.Wave.source_id).where(m.Wave.id == attempt.wave_id))
    for result in manifest.get('Results', []):
        if checkpoint:
            checkpoint()
        key = result.get('Key')
        if not key:
            continue
        if before_cloud:
            before_cloud()
        metrics['get_requests'] += 1
        report = s3.get_object(Bucket=result.get('Bucket', operation['control_bucket']), Key=key)
        etag = report.get('ETag', '').strip('"') or None
        # StreamingBody supports readable/read; TextIOWrapper's incremental
        # decoder preserves quoted CSV newlines and split UTF-8 sequences.
        with io.TextIOWrapper(report['Body'], encoding='utf-8', errors='replace', newline='') as stream:
            rows = []
            for row in csv.reader(stream):
                if len(row)<7:
                    continue
                rows.append(row[:7])
                if len(rows)==PAGE:
                    if checkpoint:
                        checkpoint()
                    _packet(session, attempt, source_id, rows, key, etag, pending_only=pending_only)
                    rows.clear()
            if rows:
                if checkpoint:
                    checkpoint()
                _packet(session, attempt, source_id, rows, key, etag, pending_only=pending_only)
    attempt.report_manifest_key = manifest_key
    attempt.report_manifest_etag = response.get('ETag', '').strip('"') or None
    return True, metrics
