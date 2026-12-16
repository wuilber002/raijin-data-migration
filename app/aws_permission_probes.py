"""Small, independently testable building blocks for AWS permission probes.

Metadata describes what the operation actually does, not what an IAM policy
would allow. No mutating operation is provided by this initial registry.
"""
from dataclasses import dataclass
import re
from typing import Callable


@dataclass(frozen=True)
class ProbeDefinition:
    permission: str
    method: str
    effect: str
    may_cost: bool
    requires_confirmation: bool


SOURCE_PROBES = {
    "s3:GetBucketLocation": ProbeDefinition("s3:GetBucketLocation", "REAL", "READ", True, False),
    "s3:ListBucket": ProbeDefinition("s3:ListBucket", "REAL", "READ", True, False),
    "s3:GetObject": ProbeDefinition("s3:GetObject", "REAL", "READ", True, False),
    "s3:GetObjectVersion": ProbeDefinition("s3:GetObjectVersion", "REAL", "READ", True, False),
}

CONNECTION_PROBES = {
    'sts:AssumeRole': ProbeDefinition('sts:AssumeRole', 'REAL', 'READ', True, False),
    's3:GetBucketLocation': SOURCE_PROBES['s3:GetBucketLocation'],
    's3:ListBucket': SOURCE_PROBES['s3:ListBucket'],
    's3:PutObject': ProbeDefinition('s3:PutObject', 'REAL', 'WRITE', True, True),
    's3:CreateJob': ProbeDefinition('s3:CreateJob', 'REAL', 'WRITE', True, True),
    'iam:PassRole': ProbeDefinition('iam:PassRole', 'REAL', 'WRITE', True, True),
}

OPERATIONAL_PERMISSIONS = frozenset(('s3:PutObject', 's3:CreateJob', 'iam:PassRole'))
CONFIRMED_PUT_MARKER = '__approved_put_v1__'


def put_manifest_probe(s3, bucket, connection_id, source_id, job_id):
    """Write one uniquely named, retained test manifest without overwriting.

    The stable name and conditional write prevent a reclaimed worker from
    overwriting an existing artifact. A precondition failure is ambiguous and
    must never be interpreted as evidence that the prior request succeeded.
    """
    if not re.fullmatch(r'[0-9a-f]{32}', str(job_id)):
        raise ValueError('Invalid permission probe id')
    if type(connection_id) is not int or connection_id < 1 or type(source_id) is not int or source_id < 1:
        raise ValueError('Invalid permission probe context')
    key = f'raijin/connections/{connection_id}/sources/{source_id}/manifests/permission-probe-{job_id}.csv'
    response = s3.put_object(Bucket=bucket, Key=key, Body=b'raijin-permission-probe\n',
                             ContentType='text/csv', IfNoneMatch='*')
    return key, response


def response_evidence(response):
    """Preserve provider correlation without retaining arbitrary SDK payloads."""
    metadata = response.get('ResponseMetadata', {}) if isinstance(response, dict) else {}
    request_id = metadata.get('RequestId') or metadata.get('RequestID')
    status = metadata.get('HTTPStatusCode')
    return {'request_id': request_id if isinstance(request_id, str) and re.fullmatch(r'[A-Za-z0-9-]{1,128}', request_id) else None,
            'http_status': status if type(status) is int and 100 <= status <= 599 else None}


def simulate_permission(iam, role_arn, permission, resource, evidence_error, now):
    """IAM policy simulation is never proof of a successful live operation."""
    check = {'permission': permission, 'resource': resource, 'method': 'IAM_SIMULATION',
             'capability': f'Simulação IAM de {permission}', 'status': 'UNKNOWN', 'validated_at': now}
    try:
        response = iam.simulate_principal_policy(PolicySourceArn=role_arn,
                                                  ActionNames=[permission], ResourceArns=[resource])
        evaluations = response.get('EvaluationResults') or []
        evaluation = evaluations[0] if len(evaluations) == 1 else {}
        resources = evaluation.get('ResourceSpecificResults') or []
        relevant = [item for item in resources if item.get('EvalResourceName') == resource]
        decision = (relevant[0].get('EvalResourceDecision') if len(relevant) == 1
                    else evaluation.get('EvalDecision') if not resources else None)
        if decision not in ('allowed', 'explicitDeny', 'implicitDeny'):
            raise ValueError('Unexpected IAM simulation decision')
        check['evidence'] = {**response_evidence(response), 'decision': decision,
            'message': ('Simulação de política IAM; não confirma acesso real nem políticas do endpoint ou do recurso.'
                        + (' Existem condições de contexto não fornecidas.' if evaluation.get('MissingContextValues') else ''))}
    except Exception as error:
        check['evidence'] = evidence_error(error, permission='iam:SimulatePrincipalPolicy', resource=role_arn)
    return check


def list_bucket_probe(s3, bucket: str, prefix: str, check: Callable) -> dict:
    """Run exactly one scoped ListObjectsV2 request through the evidence wrapper."""
    return check("s3:ListBucket", f"arn:aws:s3:::{bucket}",
                 f"Discovery remoto (prefixo {prefix or '/'})",
                 lambda: s3.list_objects_v2(Bucket=bucket, Prefix=prefix, MaxKeys=1))


def read_object_sample(s3, bucket, key, size, *, version_id=None):
    """Read at most one byte and always close the provider response body."""
    arguments = {'Bucket': bucket, 'Key': key}
    if size > 0:
        arguments['Range'] = 'bytes=0-0'
    if version_id is not None:
        arguments['VersionId'] = version_id
    response = s3.get_object(**arguments)
    body = response['Body']
    try:
        body.read(1)
    finally:
        body.close()
    return response
