"""Continuous P0 only: exact identity and live restore classification."""
from datetime import datetime, timezone
from types import SimpleNamespace

import pytest

from app.express_import_restore import observe


NOW = datetime(2026, 12, 27, tzinfo=timezone.utc)
READY = 'ongoing-request="false", expiry-date="Mon, 28 Dec 2026 00:00:00 GMT"'


def result(storage, **headers):
    obj = SimpleNamespace(object_key='a', version_id='v1', storage_class=storage, size_bytes=123, etag='etag')
    def head(**request):
        assert request == dict(Bucket='source', Key='a', VersionId='v1')
        return dict(dict(StorageClass=storage, VersionId='v1', ETag='"etag"', ContentLength=123), **headers)
    return observe(SimpleNamespace(head_object=head), SimpleNamespace(s3_bucket='source'), obj, NOW)


@pytest.mark.parametrize('storage', ['DEEP_ARCHIVE', 'GLACIER'])
def test_temporary_copy(storage):
    assert result(storage).state == 'ARCHIVED'
    assert result(storage, Restore='ongoing-request="true"').state == 'IN_PROGRESS'
    valid = result(storage, Restore=READY)
    assert valid.state == 'AVAILABLE' and valid.expires_at == NOW.replace(day=28)
    for day in (26, 27):
        expired = result(storage, Restore=READY.replace('28 Dec', f'{day} Dec'))
        assert expired.state == 'EXPIRED' and expired.expires_at == NOW.replace(day=day)
    for invalid in ('ongoing-request="false"', '', READY + ', ' + READY, READY + ', ongoing-request=invalid'):
        assert result(storage, Restore=invalid).state == 'UNVERIFIED'


def test_direct_and_tiering():
    for storage in ('GLACIER_IR', 'STANDARD', 'STANDARD_IA', 'INTELLIGENT_TIERING'):
        assert result(storage).state == 'AVAILABLE'
    for archive in ('ARCHIVE_ACCESS', 'DEEP_ARCHIVE_ACCESS'):
        assert result('INTELLIGENT_TIERING', ArchiveStatus=archive).state == 'ARCHIVED'
        assert result('INTELLIGENT_TIERING', ArchiveStatus=archive,
                      Restore='ongoing-request="true"').state == 'IN_PROGRESS'
    assert result('INTELLIGENT_TIERING', ArchiveStatus='NEW').state == 'UNVERIFIED'


@pytest.mark.parametrize('headers', [dict(ETag=None), dict(ContentLength=0), dict(VersionId='v2'),
                                      dict(DeleteMarker=True), dict(StorageClass='STANDARD')])
def test_identity_mismatch_never_triggers_restore(headers):
    assert result('DEEP_ARCHIVE', **headers).state == 'UNVERIFIED'
    assert result('DEEP_ARCHIVE', Restore=READY.replace('28 Dec','26 Dec'), **headers).state == 'UNVERIFIED'
