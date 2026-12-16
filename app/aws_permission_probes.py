"""Small, independently testable building blocks for AWS permission probes.

Metadata describes what the operation actually does, not what an IAM policy
would allow. No mutating operation is provided by this initial registry.
"""
from dataclasses import dataclass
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
    's3:PutObject': ProbeDefinition('s3:PutObject', 'SIMULATED', 'READ', True, False),
    's3:CreateJob': ProbeDefinition('s3:CreateJob', 'SIMULATED', 'READ', True, False),
    'iam:PassRole': ProbeDefinition('iam:PassRole', 'SIMULATED', 'READ', True, False),
}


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
        check['evidence'] = {'decision': decision,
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
    body = s3.get_object(**arguments)['Body']
    try:
        body.read(1)
    finally:
        body.close()
