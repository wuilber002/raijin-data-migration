from botocore.exceptions import ClientError
from sqlalchemy import update

from app import aws_auth_blocker as auth, main, wave_health
from test_aws_auth_blocker import connected, session


def test_aws_context_isolation_and_clear(session):
    source, wave, *_ = connected(session)
    other, second, *_ = connected(session, 'other', connection=source.aws_connection, region='sa-east-1')
    error = ClientError({'Error': {'Code': 'InvalidClientTokenId',
        'Message': 'The security token included in the request is invalid.'},
        'ResponseMetadata': {'RequestId': 'req1'}}, 'AssumeRole')
    assert auth.record_failure(session, source, error)
    session.commit()
    result = wave_health.collect(session)
    assert result['waves'] == {wave.id: {'severity':'danger', 'incident':0}}
    assert result['incidents'][0]['message'] == error.response['Error']['Message']
    assert result['incidents'][0]['request_id'] == 'req1'
    session.execute(update(auth.blocks).values(state='CLEARED'))
    assert not wave_health.collect(session)['waves']


def test_poll_recovery_and_normal_wait(session):
    _, wave, *_ = connected(session)
    wave.status = 'RESTORE_DRAINING'
    task = main.Task(wave_id=wave.id, kind='POLL_RESTORE', state='READY', failure_count=99)
    session.add(task)
    session.commit()
    assert not wave_health.collect(session)['waves']
    task.error = 'ClientError (HTTP 403 InvalidClientTokenId AssumeRole): Invalid token'
    session.commit()
    assert wave_health.collect(session)['waves'][wave.id]['severity'] == 'warning'
    task.state = 'FAILED'
    session.commit()
    assert wave_health.collect(session)['waves'][wave.id]['severity'] == 'danger'
    session.add(main.Task(wave_id=wave.id, kind=task.kind, state='SUCCEEDED'))
    session.commit()
    assert not wave_health.collect(session)['waves']


def test_sensitive_message():
    assert not wave_health.safe_message('token=SECRET private-key patient')
    assert 'sensitive' not in wave_health.safe_message('Failed https://example.org/?sensitive')
