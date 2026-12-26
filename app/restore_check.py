"""Read-only, single-file check for a missing Intelligent-Tiering Batch receipt."""
import argparse
import json

from botocore.exceptions import ClientError
from sqlalchemy import select

from app import real_worker as worker
from app.restore_object_observation import tiering_state


def check(session, wave_id, attempt_id, object_id):
    wave = session.get(worker.Wave, wave_id)
    attempt = session.get(worker.RestoreAttempt, attempt_id)
    obj = session.get(worker.ObjectRecord, object_id)
    if (not wave or not attempt or not obj or attempt.wave_id != wave_id
            or not attempt.job_id or attempt.job_id != wave.batch_job_id
            or obj.wave_id != wave_id or obj.source_id != wave.source_id
            or obj.restore_attempt_id != attempt_id or not obj.is_current_revision
            or not worker.intelligent_tiering_archive_object(obj)
            or not session.scalar(select(worker.RestoreObjectResult.id).where(
                worker.RestoreObjectResult.object_id == object_id,
                *worker.missing_batch_receipt((attempt_id,))).limit(1))):
        return {'state': 'UNVERIFIED', 'reason': 'NOT_CURRENT_PENDING_OBJECT'}
    source = wave.source
    if (source.archived_at or not source.aws_connection or source.aws_connection.archived_at
            or source.aws_bucket_region != attempt.aws_region or source.aws_region != attempt.aws_region):
        return {'state': 'UNVERIFIED', 'reason': 'ROUTE_UNVERIFIED'}
    args = dict(Bucket=source.s3_bucket, Key=obj.object_key,
                ExpectedBucketOwner=source.aws_connection.aws_account_id)
    if obj.version_id:
        args['VersionId'] = obj.version_id
    elif obj.etag:
        args['IfMatch'] = '"' + obj.etag.strip('"') + '"'
    else:
        return {'state': 'UNVERIFIED', 'reason': 'NO_IDENTITY'}
    client, _, _ = worker.aws_clients(session.get(worker.RuntimeSettings, 1), attempt.aws_region, source)
    head = client.head_object(**args)
    if (head.get('ContentLength') != obj.size_bytes
            or (obj.version_id and head.get('VersionId') != obj.version_id)
            or (obj.etag and (head.get('ETag') or '').strip('"') != obj.etag.strip('"'))):
        return {'state': 'UNVERIFIED', 'reason': 'IDENTITY_MISMATCH'}
    return {'state': tiering_state(head), 'archive_status': head.get('ArchiveStatus'),
            'storage_class': head.get('StorageClass'), 'checked_at': worker.utcnow().isoformat()}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ('wave', 'attempt', 'object'):
        parser.add_argument('--' + name, required=True, type=int)
    args = parser.parse_args()
    try:
        with worker.SessionLocal() as session:
            result = check(session, args.wave, args.attempt, args.object)
    except ClientError as exc:
        result = {'state': 'UNVERIFIED', 'operation': exc.operation_name,
                  'http_status': exc.response.get('ResponseMetadata', {}).get('HTTPStatusCode')}
    except Exception as exc:
        result = {'state': 'UNVERIFIED', 'reason': type(exc).__name__}
    print(json.dumps({**vars(args), **result}))
    return int(result['state'] == 'UNVERIFIED')


if __name__ == '__main__':
    raise SystemExit(main())
