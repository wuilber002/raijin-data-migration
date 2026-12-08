"""Calendar/DST and bounded PAR transport, with no cloud access."""
from datetime import datetime, timezone
import base64
import json
import subprocess

import pytest
from app.executive_cron import Schedule, Invalid
from app import executive_par as par, executive_par_child as child

UTC=timezone.utc
URL='https://objectstorage.sa-saopaulo-1.oraclecloud.com/p/TEST_ONLY_TOKEN/n/test/b/reports/o/'


def test_default_zone_hourly_utc_reference_and_leap_day_preview():
    start=datetime(2026,12,7,13,1,tzinfo=UTC)
    values=Schedule().upcoming(start)
    assert values[0]==datetime(2026,12,7,14,tzinfo=UTC) and len(values)==5
    assert len(Schedule('0 0 29 2 *','UTC').upcoming(start))==5


@pytest.mark.parametrize('cron',['* * * * *','*/10 * * * *','0,5 * * * *','59,0 * * * *',
    '0 25 * * *','0 0 32 * *','0 0 * 13 *','0 0 * * 8','0 0 * *',
    '@hourly','0 * * * MON','*/0 * * * *','0 0 31 2 *'])
def test_invalid_or_too_frequent_cron_is_rejected(cron):
    with pytest.raises(Invalid):
        Schedule(cron).next(datetime(2026,12,7,tzinfo=UTC))


def test_dst_skips_nonexistent_and_keeps_repeated_times_and_dom_dow_or():
    gap=Schedule('30 2 * * *','America/New_York')
    assert gap.next(datetime(2026,3,8,0,tzinfo=UTC))==datetime(2026,3,9,6,30,tzinfo=UTC)
    fold=Schedule('30 1 * * *','America/New_York').upcoming(datetime(2026,11,1,0,tzinfo=UTC),2)
    assert fold==[datetime(2026,11,1,5,30,tzinfo=UTC),datetime(2026,11,1,6,30,tzinfo=UTC)]
    assert Schedule('0 0 15 * 1','UTC').next(datetime(2026,12,7,1,tzinfo=UTC))==datetime(2026,12,14,tzinfo=UTC)


@pytest.mark.parametrize('zone',['','../UTC','Not/AZone'])
def test_invalid_zone(zone):
    with pytest.raises(Invalid): Schedule(zone=zone)


@pytest.mark.parametrize('value',['http://127.0.0.1/p/x/n/n/b/b/o/',URL+'file.csv',
    URL+'?x=secret',URL+'#secret',URL.replace('objectstorage.','user@objectstorage.'),
    URL.replace('.oraclecloud.com','.oraclecloud.com.evil.test'),URL+'\n',URL.replace('https:','file:')])
def test_par_url_rejects_noncanonical_or_unsafe_endpoints(value):
    with pytest.raises(par.Invalid,match='PAR_URL_INVALID'): par.normalize_url(value)


@pytest.mark.parametrize('prefix',['','../x','a//b','a/./b','a\\b','a?b','%2e%2e','a#x','x\x00y'])
def test_prefix_rejects_path_and_query_tricks(prefix):
    with pytest.raises(par.Invalid): par.object_url(URL,prefix,'project-report.csv')


def test_encryption_is_context_bound_and_object_key_never_contains_project_input():
    cipher=par.Cipher('test-secret')
    encrypted=cipher.encrypt(URL)
    assert 'TEST_ONLY_TOKEN' not in encrypted and cipher.decrypt(encrypted)==URL
    with pytest.raises(par.Invalid): par.Cipher('other-secret').decrypt(encrypted)
    assert par.object_url(URL,'Reports Raijin','project-report.csv')==URL+'Reports%20Raijin/report/project-report.csv'
    with pytest.raises(par.Invalid): par.object_url(URL,'test','../unsafe.csv')


def test_transport_hard_timeout_kills_and_reaps_without_secret_argv(monkeypatch):
    class Process:
        returncode=0
        def __init__(self,args,**kwargs):
            self.killed=False;self.calls=0
            assert URL not in str(args) and 'POSTGRES_PASSWORD' not in str(kwargs['env'])
        def communicate(self,payload=None,timeout=None):
            self.calls+=1
            if self.calls==1:
                assert json.loads(payload)['url']==URL+'test/report/x.csv'
                raise subprocess.TimeoutExpired('child',timeout)
            assert self.killed
            return b'',b''
        def kill(self): self.killed=True
    monkeypatch.setattr(par.subprocess,'Popen',Process)
    assert par.request('PUT',URL+'test/report/x.csv',body=b'x',timeout=1)=={'status':0,'code':'PAR_TIMEOUT'}


def test_child_sends_conditional_headers_and_never_reads_error_body(monkeypatch):
    class Response:
        status=403
        def getheader(self,key,default=''): return 'request-123' if key=='opc-request-id' else default
        def read(self,*_a): pytest.fail('Provider error body leaked/read')
    class Connection:
        def __init__(self,*_a,**_k): pass
        def request(self,method,path,**kw):
            assert method=='PUT' and 'If-None-Match' in kw['headers']
        def getresponse(self): return Response()
        def close(self): pass
    monkeypatch.setattr(child,'PublicHTTPS',Connection)
    result=child.execute({'method':'PUT','url':URL+'p/report/test.csv',
        'headers':{'If-None-Match':'*'},'body':base64.b64encode(b'csv').decode()})
    assert result=={'status':403,'request_id':'request-123'}


@pytest.mark.parametrize('address',['127.0.0.1','10.0.0.1','169.254.169.254','::1','fd00::1'])
def test_child_refuses_private_dns_before_connect(monkeypatch,address):
    monkeypatch.setattr(child.socket,'getaddrinfo',lambda *_a,**_k:[(2,1,6,'',(address,443))])
    monkeypatch.setattr(child.socket,'create_connection',lambda *_a,**_k:pytest.fail('SSRF'))
    with pytest.raises(ValueError): child.PublicHTTPS('objectstorage.test.oraclecloud.com').connect()
