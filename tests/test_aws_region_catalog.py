import pytest
from email.message import Message

from app.aws_region_catalog import (CatalogError, MAX_BYTES, URL, SUPPLEMENT_URL, fetch_public_region_catalog,
                                    parse_public_region_catalog, parse_supplemental_region_catalog)


CODES = ['us-east-1', 'sa-east-1', 'us-west-1', 'us-west-2', 'eu-west-1',
         'eu-west-2', 'eu-west-3', 'ap-east-1', 'ap-south-1', 'ca-central-1']


def page(rows=None, header='<th>Name</th><th>Code</th>'):
    rows = rows if rows is not None else [(f'Região {code}', code) for code in CODES]
    return ('<html><table><tr>' + header + '</tr>' + ''.join(
        f'<tr><td>{name}</td><td><code>{code}</code></td></tr>' for name, code in rows) + '</table></html>').encode()


def headings(codes=None):
    return ''.join(f'<h2>Region {code} — <code>{code}</code></h2>' for code in (codes or CODES)).encode()


def test_public_reference_parser_returns_sorted_names():
    result = parse_public_region_catalog(page())
    assert len(result) == 10 and result[0] == {'code':'ap-east-1', 'name':'Região ap-east-1'}
    assert next(row for row in result if row['code'] == 'sa-east-1')['name'] == 'Região sa-east-1'


@pytest.mark.parametrize('content', [b'', b'x' * (MAX_BYTES + 1), b'\xff', page([]),
    page(header='<th>Other</th><th>Code</th>'), page([('Bad', 'us-east-1/secret')]),
    page([(f'name-{code}', code) for code in CODES] + [('duplicate', 'us-east-1')])])
def test_rejects_incomplete_or_ambiguous_responses(content):
    with pytest.raises(CatalogError): parse_public_region_catalog(content)


def test_fetch_uses_fixed_anonymous_endpoint_and_limited_read():
    class Response:
        def __init__(self, url): self.url = url; self.headers = Message()
        def __enter__(self): return self
        def __exit__(self, *_): return False
        def geturl(self): return self.url
        def read(self, limit):
            assert limit == MAX_BYTES + 1
            return page() if self.url == URL else headings(CODES + ['cn-north-1'])
    class Opener:
        def open(self, request, timeout):
            assert request.full_url in (URL, SUPPLEMENT_URL) and timeout == 20
            assert not request.has_header('Authorization')
            return Response(request.full_url)
    result = fetch_public_region_catalog(opener=Opener())
    assert len(result) == 11 and any(row['code'] == 'cn-north-1' for row in result)
    assert next(row for row in result if row['code'] == 'us-east-1')['name'] == 'Região us-east-1'


@pytest.mark.parametrize('declared', ['1', str(MAX_BYTES + 1), 'invalid', '-1', '10, 10', 'duplicate', '9' * 5000])
def test_fetch_rejects_invalid_or_incomplete_declared_length(declared):
    class Response:
        def __init__(self, url):
            self.url = url
            self.headers = Message()
            self.headers.add_header('Content-Length', '10' if declared == 'duplicate' else declared)
            if declared == 'duplicate': self.headers.add_header('Content-Length', '10')
        def __enter__(self): return self
        def __exit__(self, *_): return False
        def geturl(self): return self.url
        def read(self, _limit): return page()
    class Opener:
        def open(self, request, timeout): return Response(request.full_url)
    with pytest.raises(CatalogError): fetch_public_region_catalog(opener=Opener())


def test_fetch_accepts_exact_declared_length():
    class Response:
        def __init__(self, url):
            self.url = url
            self.data = page() if url == URL else headings(CODES)
            self.headers = Message()
            self.headers.add_header('Content-Length', str(len(self.data)))
        def __enter__(self): return self
        def __exit__(self, *_): return False
        def geturl(self): return self.url
        def read(self, _limit): return self.data
    class Opener:
        def open(self, request, timeout): return Response(request.full_url)
    assert len(fetch_public_region_catalog(opener=Opener())) == len(CODES)


def test_supplement_rejects_truncated_and_duplicate_headings():
    with pytest.raises(CatalogError): parse_supplemental_region_catalog(headings(['us-east-1']))
    with pytest.raises(CatalogError): parse_supplemental_region_catalog(headings(CODES + ['us-east-1']))
