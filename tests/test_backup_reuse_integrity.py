import hashlib
import io
from types import SimpleNamespace

import pytest

from app.backup_reuse_integrity import verify_recorded_object


DATA = b'verified backup'
SHA = hashlib.sha256(DATA).hexdigest()
RECORD = {'state': 'SUCCEEDED', 'size_bytes': len(DATA), 'sha256': SHA, 'object_name': 'update/object.dump'}


class Client:
    def __init__(self, data=DATA):
        self.data = data
        self.closed = False
        self.calls = []
    def head_object(self, namespace, bucket, name):
        self.calls.append(('head', namespace, bucket, name))
        return SimpleNamespace(headers={'ETag':'object-version', 'opc-meta-raijin-sha256':SHA,
                                       'opc-meta-raijin-size':str(len(DATA))})
    def get_object(self, namespace, bucket, name, **kwargs):
        self.calls.append(('get', namespace, bucket, name, kwargs))
        def close(): self.closed = True
        return SimpleNamespace(data=SimpleNamespace(raw=io.BytesIO(self.data), close=close))


def test_verifies_actual_remote_bytes_and_pins_version():
    client = Client()
    assert verify_recorded_object(client, 'ns', 'bucket', RECORD)['size_bytes'] == len(DATA)
    assert client.calls[-1][-1] == {'if_match':'object-version'}
    assert client.closed


@pytest.mark.parametrize('data', [b'corrupt', DATA[:-1], DATA+b'extra', b'x'*len(DATA)])
def test_rejects_mismatch_and_closes_remote_stream(data):
    client = Client(data)
    with pytest.raises(ValueError, match='integrity mismatch'):
        verify_recorded_object(client, 'ns', 'bucket', RECORD)
    assert client.closed


@pytest.mark.parametrize('changes', [{'state':'FAILED'}, {'sha256':None}, {'size_bytes':0}, {'object_name':''}])
def test_rejects_unusable_record_without_cloud_call(changes):
    client = Client()
    with pytest.raises(ValueError):
        verify_recorded_object(client, 'ns', 'bucket', {**RECORD, **changes})
    assert client.calls == []


@pytest.mark.parametrize('headers', [{}, {'etag':'v1', 'opc-meta-raijin-size':str(len(DATA))},
    {'etag':'v1', 'opc-meta-raijin-size':str(len(DATA)), 'opc-meta-raijin-sha256':'a'*64}])
def test_rejects_missing_or_mismatched_provider_metadata_before_download(headers):
    client = Client()
    client.head_object = lambda *_args: SimpleNamespace(headers=headers)
    with pytest.raises(ValueError, match='metadata mismatch'):
        verify_recorded_object(client, 'ns', 'bucket', RECORD)
    assert client.calls == []
