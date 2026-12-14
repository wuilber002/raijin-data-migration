from types import SimpleNamespace

import pytest

from app.backup_oci_identity import discover_and_check_bucket


def test_namespace_is_discovered_and_bucket_check_is_read_only():
    calls = []
    signer = SimpleNamespace(tenancy_id='ocid1.tenancy.test')
    class Client:
        def __init__(self, configuration, **kwargs):
            assert configuration == {'region': 'sa-saopaulo-1'}
            assert kwargs['signer'] is signer
        def get_namespace(self):
            calls.append('namespace')
            return SimpleNamespace(data='discovered-ns')
        def get_bucket(self, namespace, bucket):
            calls.append((namespace, bucket))
            return SimpleNamespace(data=SimpleNamespace(name=bucket))
    result = discover_and_check_bucket('sa-saopaulo-1', 'backups',
                                       signer_factory=lambda: signer, client_factory=Client)
    assert calls == ['namespace', ('discovered-ns', 'backups')]
    assert result['namespace'] == 'discovered-ns'
    assert result['write_checked'] is False


def test_private_endpoint_and_ca_are_preserved():
    signer = SimpleNamespace(tenancy_id='tenancy')
    class Client:
        def __init__(self, configuration, **kwargs):
            assert kwargs['service_endpoint'] == 'https://private.example'
            self.base_client = SimpleNamespace(session=SimpleNamespace(verify=True))
        def get_namespace(self):
            assert self.base_client.session.verify == '/ca.pem'
            return SimpleNamespace(data='ns')
        def get_bucket(self, namespace, bucket):
            return SimpleNamespace(data=SimpleNamespace(name=bucket))
    discover_and_check_bucket('region-1', 'backup', signer_factory=lambda: signer,
        client_factory=Client, runtime={'object_storage_endpoint_url': 'https://private.example',
                                       'object_storage_ca_bundle_path': '/ca.pem'})


def test_missing_tenancy_is_fail_closed():
    with pytest.raises(ValueError, match='tenancy'):
        discover_and_check_bucket('r', 'b', signer_factory=lambda: object(), client_factory=lambda *a, **k: None)
