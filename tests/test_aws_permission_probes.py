from app.aws_permission_probes import SOURCE_PROBES, list_bucket_probe, read_object_sample, response_evidence, simulate_permission
import pytest


def test_list_probe_runs_only_the_requested_prefix():
    class S3:
        calls = []

        def list_objects_v2(self, **kwargs):
            self.calls.append(kwargs)
            return {"Contents": []}

    client = S3()

    def check(permission, resource, capability, operation):
        return {"permission": permission, "resource": resource,
                "capability": capability, "result": operation()}

    result = list_bucket_probe(client, "bucket-a", "data/", check)
    assert client.calls == [{"Bucket": "bucket-a", "Prefix": "data/", "MaxKeys": 1}]
    assert result["permission"] == "s3:ListBucket"
    assert result["resource"] == "arn:aws:s3:::bucket-a"


def test_probe_metadata_does_not_promise_free_requests_or_modify_data():
    for probe in SOURCE_PROBES.values():
        assert probe.method == "REAL"
        assert probe.effect == "READ"
        assert probe.may_cost
        assert not probe.requires_confirmation


def test_success_evidence_keeps_only_safe_aws_correlation():
    assert response_evidence({'ResponseMetadata': {'RequestId': 'REQ-123', 'HTTPStatusCode': 200,
        'Authorization': 'secret'}}) == {'request_id': 'REQ-123', 'http_status': 200}
    assert response_evidence({'ResponseMetadata': {'RequestId': 'secret=value', 'HTTPStatusCode': '200'}}) == {
        'request_id': None, 'http_status': None}


def test_simulated_allow_never_claims_live_access():
    class Iam:
        def simulate_principal_policy(self, **kwargs):
            assert kwargs['ActionNames'] == ['s3:PutObject']
            return {'EvaluationResults': [{'EvalDecision': 'allowed'}]}

    result = simulate_permission(Iam(), 'role-arn', 's3:PutObject', 'arn:aws:s3:::bucket/test',
                                 lambda *_a, **_k: {}, 'time')
    assert result['method'] == 'IAM_SIMULATION' and result['status'] == 'UNKNOWN'
    assert result['evidence']['decision'] == 'allowed'
    assert 'não confirma acesso real' in result['evidence']['message']


def test_simulation_uses_per_resource_decision_and_reports_missing_context():
    class Iam:
        def simulate_principal_policy(self, **_kwargs):
            return {'EvaluationResults': [{'EvalDecision': 'allowed', 'MissingContextValues': ['aws:SourceVpce'],
                'ResourceSpecificResults': [{'EvalResourceName': 'bucket/key', 'EvalResourceDecision': 'implicitDeny'}]}]}
    result = simulate_permission(Iam(), 'role-arn', 's3:PutObject', 'bucket/key', lambda *_a, **_k: {}, 'time')
    assert result['status'] == 'UNKNOWN' and result['evidence']['decision'] == 'implicitDeny'
    assert 'contexto não fornecidas' in result['evidence']['message']


def test_read_sample_closes_body_even_when_read_fails():
    class Body:
        closed = False
        def read(self, size):
            assert size == 1
            raise OSError('interrupted')
        def close(self):
            self.closed = True
    class S3:
        def get_object(self, **kwargs):
            assert kwargs == {'Bucket': 'bucket', 'Key': 'key', 'Range': 'bytes=0-0', 'VersionId': 'version'}
            return {'Body': body}
    body = Body()
    with pytest.raises(OSError):
        read_object_sample(S3(), 'bucket', 'key', 4, version_id='version')
    assert body.closed
