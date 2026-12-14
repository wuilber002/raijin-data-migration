"""Discover backup namespace and inspect a bucket with instance identity."""
import json
import os


def instance_client(region, *, signer_factory=None, client_factory=None, runtime=None):
    """Create an instance-principal client honoring deployed endpoint and CA."""
    if signer_factory is None or client_factory is None:
        import oci
        signer_factory = signer_factory or oci.auth.signers.InstancePrincipalsSecurityTokenSigner
        client_factory = client_factory or oci.object_storage.ObjectStorageClient
    signer = signer_factory()
    tenancy_id = getattr(signer, 'tenancy_id', None)
    if not isinstance(tenancy_id, str) or not tenancy_id:
        raise ValueError('instance tenancy is unavailable')
    if runtime is None:
        path = os.environ.get('OCI_RUNTIME_CONFIG_FILE')
        if path:
            with open(path, encoding='utf-8') as source:
                runtime = json.load(source)
        else:
            runtime = {}
    if not isinstance(runtime, dict):
        raise ValueError('invalid OCI runtime configuration')
    endpoint = str(runtime.get('object_storage_endpoint_url') or '').strip()
    ca_bundle = str(runtime.get('object_storage_ca_bundle_path') or '').strip()
    options = {'signer': signer, 'timeout': (5, 30)}
    if endpoint:
        options['service_endpoint'] = endpoint
    client = client_factory({'region': region}, **options)
    if ca_bundle:
        client.base_client.session.verify = ca_bundle
    return signer, client


def discover_and_check_bucket(region, bucket, *, signer_factory=None, client_factory=None, runtime=None):
    """Read-only access check. It does not prove upload or restore permission.

    Factories are injectable to test without a network or instance credentials.
    Network/service errors deliberately propagate for the boundary layer to
    sanitize; no raw credentials or signed URLs should be logged.
    """
    signer, client = instance_client(region, signer_factory=signer_factory,
                                     client_factory=client_factory, runtime=runtime)
    tenancy_id = signer.tenancy_id
    namespace = client.get_namespace().data
    if not isinstance(namespace, str) or not namespace.strip() or namespace != namespace.strip():
        raise ValueError('object storage namespace is unavailable')
    info = client.get_bucket(namespace, bucket).data
    if getattr(info, 'name', None) != bucket:
        raise ValueError('bucket identity mismatch')
    return {'namespace': namespace, 'tenancy_id': tenancy_id, 'region': region,
            'bucket': bucket, 'read_checked': True, 'write_checked': False}
