from types import SimpleNamespace

import pytest

from app.backup_oci_identity import bucket_region_from_ocid, discover_and_check_bucket, discover_private_bucket


@pytest.mark.parametrize(('ocid', 'expected'), [
    ('ocid1.bucket.oc1.vcp.example', 'sa-vinhedo-1'),
    ('ocid1.bucket.oc1.sa-saopaulo-1.example', 'sa-saopaulo-1'),
    ('ocid1.bucket.oc1.unknown.example', None),
    ('ocid1.bucket.oc1..example', None),
    ('private:ns:bucket', None),
])
def test_bucket_region_requires_recognized_regional_ocid(ocid, expected):
    assert bucket_region_from_ocid(ocid) == expected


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


def test_same_name_in_wrong_region_is_not_accepted():
    class Client:
        def __init__(self, *args, **kwargs): pass
        def get_namespace(self): return SimpleNamespace(data='ns')
        def get_bucket(self, namespace, name):
            return SimpleNamespace(data=SimpleNamespace(name=name, id='ocid1.bucket.oc1.gru.other'))
    with pytest.raises(ValueError, match='OCID mismatch'):
        discover_and_check_bucket('sa-vinhedo-1', 'bucket', expected_bucket_id='ocid1.bucket.oc1.vcp.expected',
                                  signer_factory=lambda: SimpleNamespace(tenancy_id='tenancy'), client_factory=Client)


def test_private_inventory_discovers_region_from_authoritative_bucket():
    signer = SimpleNamespace(tenancy_id='tenancy')
    class Client:
        def __init__(self, config, **kwargs):
            assert config == {} and kwargs['service_endpoint'] == 'https://private.example'
        def get_namespace(self): return SimpleNamespace(data='ns')
        def get_bucket(self, namespace, name):
            return SimpleNamespace(data=SimpleNamespace(name=name, id='ocid1.bucket.oc1.vcp.expected'))
    result = discover_private_bucket('bucket', 'private:ns:bucket', signer_factory=lambda: signer,
        client_factory=Client, runtime={'object_storage_endpoint_url':'https://private.example'})
    assert result['region'] == 'sa-vinhedo-1'
    with pytest.raises(ValueError, match='namespace mismatch'):
        discover_private_bucket('bucket', 'private:wrong:bucket', signer_factory=lambda: signer,
            client_factory=Client, runtime={'object_storage_endpoint_url':'https://private.example'})
    with pytest.raises(ValueError, match='private endpoint required'):
        discover_private_bucket('bucket', 'private:ns:bucket', signer_factory=lambda: signer,
            client_factory=Client, runtime={})
