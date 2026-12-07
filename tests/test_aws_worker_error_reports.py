"""AWS task evidence survives persistence and wave reports without provider I/O."""
import pytest
from botocore.exceptions import ClientError

from test_maintenance_http import http_runtime
from app import main, real_worker as worker


@pytest.mark.parametrize('operation,code,message',[
    ('HeadObject','403','Forbidden'),
    ('GetObject','AccessDenied','Access Denied'),
    ('AssumeRole','InvalidClientTokenId','The security token included in the request is invalid.'),
])
def test_worker_summary_preserves_aws_message_and_request_id(operation,code,message):
    error=ClientError({'Error':{'Code':code,'Message':message},
        'ResponseMetadata':{'HTTPStatusCode':403,'RequestId':'FA9H6TCYFZ2P8W3N'}},operation)
    disposition,summary=worker.classify_task_error(error)
    assert disposition=='failed'
    assert message in summary and operation in summary and 'HTTP 403' in summary
    assert '[AWS Request ID: FA9H6TCYFZ2P8W3N]' in summary


def test_worker_summary_redacts_secrets_and_rejects_untrusted_metadata():
    error=ClientError({'Error':{'Code':'token=code-secret','Message':
        'Denied s3:GetObject on arn:aws:s3:::example/key; token=token-secret '
        'secret_access_key=key-secret Bearer bearer-secret '
        'https://example.test/?X-Amz-Signature=url-secret '+('x'*2000)},
        'ResponseMetadata':{'HTTPStatusCode':403,'RequestId':'token=request-secret'}},'token=operation-secret')
    summary=worker.safe_worker_error_summary(error)
    for secret in ('code-secret','token-secret','key-secret','bearer-secret','url-secret','request-secret','operation-secret'):
        assert secret not in summary
    assert 's3:GetObject' in summary and 'arn:aws:s3:::example/key' in summary
    assert '[REDACTED]' in summary and '[REDACTED_URL]' in summary
    assert len(summary)<1400


def test_absent_aws_message_is_not_invented_but_request_id_is_retained():
    error=ClientError({'Error':{'Code':'403'},
        'ResponseMetadata':{'HTTPStatusCode':403,'RequestId':'request-123'}},'HeadObject')
    summary=worker.safe_worker_error_summary(error)
    assert 'Forbidden' not in summary and 'Access Denied' not in summary
    assert 'AWS Request ID: request-123' in summary


def test_failed_poll_retains_aws_evidence_in_task_attempt_and_wave_report(http_runtime):
    with main.SessionLocal() as session:
        source=main.Source(name='poll-error',s3_bucket='test',aws_region='us-east-1',destination_bucket='test')
        session.add(source);session.flush()
        wave=main.Wave(source_id=source.id,name='poll-error',status='RESTORING',max_bytes=1,
                       restore_days=4,restore_tier='BULK',batch_job_id='existing-batch-job')
        session.add(wave);session.flush()
        attempt=main.RestoreAttempt(wave_id=wave.id,aws_region='us-east-1',job_id=wave.batch_job_id,
                                   job_status='Complete',expected_objects=1,succeeded_objects=1)
        session.add(attempt);session.flush()
        session.add(main.ObjectRecord(source_id=source.id,wave_id=wave.id,restore_attempt_id=attempt.id,
            object_key='archive',size_bytes=1,storage_class='DEEP_ARCHIVE',state='RESTORING',
            restore_requested_at=main.utcnow()))
        task=main.Task(wave_id=wave.id,kind='POLL_RESTORE',state='RUNNING',attempts=1)
        session.add(task);session.commit()
        error=ClientError({'Error':{'Code':'403','Message':'Forbidden'},
            'ResponseMetadata':{'HTTPStatusCode':403,'RequestId':'FA9H6TCYFZ2P8W3N'}},'HeadObject')
        disposition,summary=worker.classify_task_error(error)
        assert disposition=='failed'
        worker.fail_permanently(session,task,summary)
        session.expire_all()
        report=main.wave_report(wave.id,session=session)
        assert report['polling']['state']=='FAILED'
        assert report['polling']['error']==summary
        assert report['tasks'][-1]['error']==summary
        assert summary in report['restore_attempts'][0]['failure_summary']
        assert 'Forbidden' in summary and 'FA9H6TCYFZ2P8W3N' in summary
        assert report['restore_attempts'][0]['job_id']=='existing-batch-job'
