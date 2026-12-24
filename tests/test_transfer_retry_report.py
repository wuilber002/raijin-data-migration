import json

from sqlalchemy import create_engine
from sqlalchemy.orm import Session

from app import main
from app import transfer_retry_report as report


def test_report_groups_current_queue_states_without_exposing_raw_errors(monkeypatch):
    engine = create_engine('sqlite://')
    main.Base.metadata.create_all(engine)
    with Session(engine) as session:
        source = main.Source(id=1, name='live', s3_bucket='in', aws_region='us-east-1',
                             destination_bucket='out')
        archived = main.Source(id=2, name='archived', s3_bucket='archive', aws_region='us-east-1',
                               destination_bucket='out', archived_at=main.utcnow())
        session.add_all([source, archived])
        for item_id, state, evidence, decision, source_id in [
            (1, 'RETRY_WAIT', {'last_transfer_error': {'message': 'request timed out: private-url'}}, 'scheduler reason', 1),
            (2, 'RETRY_WAIT', {'last_transfer_error': {'oci': {'http_status': 401}}}, 'scheduler reason', 1),
            (3, 'MULTIPART_RESUME', {'resume_reason': 'LEASE_EXPIRED', 'last_transfer_error': {'message': 'older timeout'}}, 'scheduler reason', 1),
            (4, 'MULTIPART_RESUME', {}, 'scheduler reason', 1),
            (5, 'READY', {}, 'scheduler reason', 1),
            (6, 'RETRY_WAIT', {}, 'scheduler reason', 2),
            (7, 'MULTIPART_RESUME', {'resume_reason': 'EXPRESS_CREATE_UNCONFIRMED'}, 'scheduler reason', 1),
        ]:
            session.add(main.TransferQueueItem(id=item_id, source_id=source_id, wave_id=100, object_id=item_id,
                size_bytes=10, state=state, priority_details_json=json.dumps(evidence), decision_reason=decision))
        session.add(main.ObjectRecord(id=1, source_id=1, object_key='files/sample.zip', size_bytes=10))
        session.commit()
        result = main.transfer_queue_retries(session)
        groups = {g['reason']: g for g in result['groups']}
        assert set(groups) == {'TIMEOUT', 'OCI_AUTH', 'LEASE_EXPIRED', 'RESUME_UNRECORDED', 'EXPRESS_CREATE_UNCONFIRMED'}
        assert groups['EXPRESS_CREATE_UNCONFIRMED']['files'][0]['retry_at'] is None
        assert all(group['bytes'] == 10 and len(group['files']) == 1 for group in groups.values())
        assert groups['TIMEOUT']['files'][0]['object_key'] == 'files/sample.zip'
        assert groups['LEASE_EXPIRED']['files'][0]['state'] == 'MULTIPART_RESUME'
        assert 'private-url' not in str(result) and not result['truncated']
        monkeypatch.setattr(report, 'REPORT_LIMIT', 1)
        assert main.transfer_queue_retries(session)['truncated']


def test_legacy_and_malformed_evidence_are_classified_conservatively():
    assert report.reason_for('MULTIPART_RESUME', '{"resume_reason":"LEASE_EXPIRED"}',
                             'EXPRESS_CREATE_UNCONFIRMED') == 'EXPRESS_CREATE_UNCONFIRMED'
    assert report.reason_for('RETRY_WAIT', 'invalid', None) == 'RETRY_UNRECORDED'
    assert report.reason_for('RETRY_WAIT', '[]', 'Retry after transfer error: Connection reset') == 'CONNECTION'
    assert report.reason_for('MULTIPART_RESUME', '{}', 'Cooperative maintenance/shutdown checkpoint; delivery evidence preserved') == 'COOPERATIVE_CHECKPOINT'
    assert report.reason_for('MULTIPART_RESUME', '{}', 'Operator approved copy-only retry after correction; no new restore') == 'OPERATOR_RETRY'
