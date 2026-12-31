"""Whole production page + actual import HTTP routes, isolated DB, no cloud.

Unlike the small modal fixtures this loads every script, the real storage-class
controls, API wrappers, authentication observer and source-summary refresh.
"""
import json
import os
import re
from datetime import datetime, timedelta, timezone
from pathlib import Path
from urllib.parse import urlsplit

import pytest
from sqlalchemy import func, select

import test_maintenance_http  # Initialise isolated application settings before importing main.
from app import main as m
from test_maintenance_http import http_runtime, client_for
from test_wave_configurations import imported, finish_waves

pytestmark=pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER')!='1',reason='Opt-in Chromium tests')
ROOT=Path(__file__).resolve().parents[1]


def test_project_waves_switch_language_without_reloading_project_data(console):
    page, _, errors, _, _ = console
    page.evaluate("closeModal('#wave-configurations-modal')")
    calls = []
    def capture(route):
        calls.append(route.request.url)
        route.fulfill(json={'project_id': 2, 'waves': [], 'sources': [],
                            'statistics_unavailable_sources': [34]})
    page.route('**/api/migration-projects/2/waves**', capture)
    page.select_option('#migration-project-select', '2')
    panel = page.locator('#migration-project-waves')
    panel.get_by_role('heading', name='Ondas do projeto', exact=False).wait_for()
    before = len(calls)
    assert before >= 1
    page.evaluate("setLanguage('en')")
    panel.get_by_role('heading', name='Project waves', exact=False).wait_for()
    assert panel.locator('select option[value=""]').inner_text() == 'All sources'
    assert panel.get_by_role('button', name='Stop new transfers and drain the project').is_visible()
    assert 'Copies already in progress finish safely.' in panel.inner_text()
    assert 'No counts were assumed.' in panel.inner_text()
    assert 'Consolidated view' in panel.locator('.project-waves-header .help').get_attribute('data-popup-text')
    page.evaluate("setLanguage('pt')")
    panel.get_by_role('heading', name='Ondas do projeto', exact=False).wait_for()
    assert len(calls) == before
    assert not errors


@pytest.mark.parametrize('initial,target',[('en','pt'),('pt','en')])
def test_complete_project_summary_relocalizes_cached_numbers_and_cost_state(console,initial,target):
    page,_,errors,_,_=console
    page.evaluate("closeModal('#wave-configurations-modal')")
    page.evaluate('(language)=>setLanguage(language)',initial)
    calls=[]
    def capture(route):
        calls.append(route.request.url)
        route.fulfill(json={'name':'Salvar','status':'READY','source_count':1234,
            'inventory':{'objects':123456,'bytes':4000000000,'transferred_objects':1234,'transferred_bytes':1000000000},
            'waves':{'total':2345},'completion':{},'cost':{'one_time':1234.56,'currency':'USD'},
            'cost_read_model':{'availability':'PREPARING'}})
    page.route('**/api/migration-projects/2/summary**',capture)
    page.select_option('#migration-project-select','2')
    panel=page.locator('#migration-project-summary')
    page.wait_for_function("document.querySelector('#migration-project-summary .metric:nth-child(2) b')?.textContent===fmt(1234)")
    before=len(calls)
    page.locator('.migration-project-state-help').focus()
    page.evaluate('window.completeSummaryOwner=document.activeElement')
    page.evaluate('(language)=>setLanguage(language)',target)
    assert panel.locator('.metric').nth(1).locator('b').inner_text()==page.evaluate('fmt(1234)')
    assert panel.locator('.metric').nth(2).locator('b').inner_text()==page.evaluate('fmt(2345)')
    assert panel.locator('.metric').nth(5).locator('.migration-project-card-footer').inner_text()==(
        'costs preparing' if target=='en' else 'custos em preparação')
    assert page.evaluate('completeSummaryOwner===document.activeElement')
    assert len(calls)==before and not errors


@pytest.mark.parametrize('initial,target',[('en','pt'),('pt','en')])
def test_complete_permission_probe_relocalizes_pending_and_completed_row(console,initial,target):
    page,_,errors,_,_=console
    page.evaluate("closeModal('#wave-configurations-modal');window.EventSource=undefined")
    page.evaluate('(language)=>setLanguage(language)',initial)
    calls=[];held=[]
    def report(route):
        if '/runs' in route.request.url:return route.fulfill(json={'items':[]})
        route.fulfill(json={'project_id':2,'project_name':'Salvar','no_history':False,
            'scope_changed_since_validation':False,'generated_at':'2026-12-25T12:00:00Z',
            'connections':[],'sources':[{'source_id':34,'source_name':'Fechar','region':'us-east-1',
                'checks':[{'scope':'SOURCE','scope_id':34,'permission':'s3:ListBucket',
                    'capability':'Discovery remoto (prefixo Salvar/)','status':'FAILED',
                    'resource':'s3://bucket/Salvar/','method':'REAL',
                    'probe_metadata':{'method':'REAL','effect':'READ','may_cost':True}}]}]})
    def probe(route):
        calls.append((route.request.method,route.request.url))
        if route.request.method=='POST':held.append(route);return
        if '/job1' in route.request.url:
            return route.fulfill(json={'id':'job1','state':'COMPLETED','updated_at':'2026-12-25T12:34:56Z',
                'result':{'checks':[{'permission':'s3:ListBucket','status':'PASSED',
                    'resource':'s3://bucket/Salvar/','evidence':{'message':'Falhou','request_id':'9007199254740993'}}]}})
        route.fulfill(json={'items':[]})
    page.route('**/api/migration-projects/2/aws-permissions-report**',report)
    page.route('**/api/migration-projects/2/aws-permission-probes**',probe)
    page.select_option('#migration-project-select','2')
    page.locator('#migration-project-aws-permissions').click()
    button=page.locator('[data-permission-retry][data-permission="s3:ListBucket"]')
    button.wait_for()
    button.click()
    page.wait_for_function("Boolean(document.querySelector('[data-permission-retry]')?.permissionProbePending)")
    assert len(held)==1
    page.evaluate('(language)=>setLanguage(language)',target)
    assert button.is_disabled()
    assert button.inner_text()==('Queued…' if target=='en' else 'Na fila…')
    assert sum(method=='POST' for method,_ in calls)==1
    held[0].fulfill(json={'id':'job1'})
    page.wait_for_function("document.querySelector('[data-permission-retry]')?.permissionProbeView?.item?.state==='COMPLETED'")
    evidence=button.locator('xpath=../preceding-sibling::td[1]')
    assert 'Falhou' in evidence.inner_text() and '9007199254740993' in evidence.inner_text()
    before=len(calls)
    button.focus()
    page.evaluate('(language)=>setLanguage(language)',initial)
    assert button.evaluate('node=>node===document.activeElement')
    assert evidence.inner_text().startswith('Individual test' if initial=='en' else 'Teste individual')
    assert len(calls)==before and sum(method=='POST' for method,_ in calls)==1 and not errors


@pytest.mark.parametrize('initial,target',[('en','pt'),('pt','en')])
@pytest.mark.parametrize('kind',['project','source','connection'])
def test_complete_permission_batch_preserves_consent_and_single_submission(console,initial,target,kind):
    page,_,errors,_,_=console
    page.evaluate("closeModal('#wave-configurations-modal');window.EventSource=undefined")
    page.evaluate('(language)=>setLanguage(language)',initial)
    calls=[];held=[]
    check={'scope':'CONNECTION' if kind=='connection' else 'SOURCE','scope_id':5 if kind=='connection' else 34,
        'probe_source_id':34,'permission':'sts:AssumeRole' if kind=='connection' else 's3:ListBucket',
        'capability':'Assumir role' if kind=='connection' else 'Discovery remoto (prefixo Salvar/)',
        'status':'FAILED','resource':'s3://bucket/Salvar/','method':'REAL',
        'probe_metadata':{'method':'REAL','effect':'READ','may_cost':True}}
    def report(route):
        if '/runs' in route.request.url:return route.fulfill(json={'items':[]})
        route.fulfill(json={'project_id':2,'project_name':'Salvar','no_history':False,
            'scope_changed_since_validation':False,'generated_at':'2026-12-25T12:00:00Z',
            'connections':[{'connection_label':'Salvar','region':'us-east-1','source_ids':[34],
                'control_bucket':'control','checks':[check]}] if kind=='connection' else [],
            'sources':[] if kind=='connection' else [{'source_id':34,'source_name':'Fechar','region':'us-east-1','checks':[check]}]})
    def batch(route):
        calls.append((route.request.method,route.request.url))
        if route.request.method=='POST':held.append(route);return
        route.fulfill(json={'items':[{'id':'item1','scope':check['scope'],'source_id':34,
            'permission':check['permission'],'prefix':None if kind=='connection' else 'Salvar/',
            'state':'COMPLETED','updated_at':'2026-12-25T12:34:56Z',
            'result':{'checks':[{'permission':check['permission'],'status':'PASSED','evidence':{'message':'Falhou'}}]}}]})
    page.route('**/api/migration-projects/2/aws-permissions-report**',report)
    page.route('**/api/migration-projects/2/aws-permission-probes**',lambda route:route.fulfill(json={'items':[]}))
    page.route('**/api/migration-projects/2/aws-permission-batches**',batch)
    page.select_option('#migration-project-select','2')
    page.locator('#migration-project-aws-permissions').click()
    selector='[data-permission-run][data-permission-role="MIGRATION"]' if kind=='project' else '[data-probe-batch-source][data-probe-batch-scope="'+kind.upper()+'"]'
    button=page.locator(selector);button.wait_for()
    button.click()
    page.locator('#confirm-modal').wait_for(state='visible')
    page.evaluate('(language)=>setLanguage(language)',target)
    assert sum(method=='POST' for method,_ in calls)==0
    page.locator('#confirm-modal-submit').click()
    page.wait_for_function("Boolean(document.querySelector("+repr(selector)+")?.permissionBatchPending)")
    assert len(held)==1 and button.is_disabled()
    page.evaluate('(language)=>setLanguage(language)',initial)
    assert button.is_disabled() and sum(method=='POST' for method,_ in calls)==1
    held[0].fulfill(json={'id':'batch1','total':1})
    page.wait_for_function("!document.querySelector("+repr(selector)+").disabled")
    before=len(calls)
    button.focus()
    page.evaluate('(language)=>setLanguage(language)',target)
    assert button.evaluate('node=>node===document.activeElement')
    assert len(calls)==before and sum(method=='POST' for method,_ in calls)==1 and not errors


@pytest.mark.parametrize('initial,target',[('en','pt'),('pt','en')])
@pytest.mark.parametrize('new_attempt',[False,True])
def test_complete_restore_certification_consent_is_live_and_submission_is_unique(console,initial,target,new_attempt):
    page,_,errors,_,_=console
    page.evaluate("closeModal('#wave-configurations-modal');window.EventSource=undefined")
    page.evaluate('(language)=>setLanguage(language)',initial)
    requests=[];held=[];state={'accepted':False}
    def report(route):
        if '/runs' in route.request.url:return route.fulfill(json={'items':[]})
        candidate={'source_id':34,'source_name':'Salvar','eligible':True,
            'storage_class':'DEEP_ARCHIVE','object_key':'private/test-object','size_bytes':2048}
        if new_attempt: candidate.update(existing_wave_id=64,status='COMPLETED',wave_name='Previous')
        if state['accepted']:candidate.update(existing_wave_id=765432,status='READY_FOR_RESTORE',wave_name='Current')
        route.fulfill(json={'project_id':2,'project_name':'Salvar','no_history':False,
            'scope_changed_since_validation':False,'generated_at':'2026-12-25T12:00:00Z','sources':[],
            'connections':[{'connection_label':'Connection','region':'us-east-1','source_ids':[34],
                'control_bucket':'control','checks':[],'restore_test':candidate}]})
    def submit(route):
        requests.append(route.request.post_data_json);held.append(route)
    page.route('**/api/migration-projects/2/aws-permissions-report**',report)
    page.route('**/api/migration-projects/2/aws-permission-probes**',lambda route:route.fulfill(json={'items':[]}))
    page.route('**/api/migration-projects/2/sources/34/restore-permission-test',submit)
    page.select_option('#migration-project-select','2')
    page.locator('#migration-project-aws-permissions').click()
    button=page.locator('[data-connection-restore-test]');button.wait_for()
    button.click()
    page.locator('#confirm-modal').wait_for(state='visible')
    page.evaluate('(language)=>setLanguage(language)',target)
    message=page.locator('#confirm-modal-message').inner_text()
    assert ('custo AWS' if target=='pt' else 'AWS charges') in message
    assert len(requests)==0
    page.locator('#confirm-modal-submit').click()
    page.wait_for_function("Boolean(document.querySelector('[data-connection-restore-test]')?.restoreCertificationPending)")
    page.evaluate('(language)=>setLanguage(language)',initial)
    assert button.is_disabled()
    assert requests==[{'confirmed':True,'new_attempt':new_attempt,'restore_tier':'BULK','restore_days':3}]
    state['accepted']=True
    held[0].fulfill(status=201,json={'project_id':2,'source_id':34,'wave_id':765432,'reused':False})
    page.wait_for_function("document.querySelector('[data-connection-restore-test]')?.restoreCertificationView?.candidate?.existing_wave_id===765432")
    page.evaluate('(language)=>setLanguage(language)',target)
    assert '#765432' in button.inner_text()
    assert len(requests)==1 and not errors
    link=page.locator('[data-permission-certification-wave]')
    assert link.inner_text()=='Current'
    assert link.get_attribute('data-certification-navigation-project')=='2'
    link.click()
    page.wait_for_function("document.querySelector('#project-aws-permissions-modal').classList.contains('hidden')")
    page.locator('.notification-message').filter(has_text=page.evaluate(
        "t('certificationNavigation.opened',{id:'765432'})")).wait_for()
    assert page.locator('#source-select').input_value()=='34'
    assert len(requests)==1 and not errors


@pytest.mark.parametrize('initial,target',[('en','pt'),('pt','en')])
@pytest.mark.parametrize('failure',[False,True])
def test_complete_permission_report_opening_preserves_pending_owner_and_live_feedback(console,initial,target,failure):
    page,_,errors,_,_=console
    page.evaluate("closeModal('#wave-configurations-modal');window.EventSource=undefined")
    page.evaluate('(language)=>setLanguage(language)',initial)
    calls=[];held=[]
    def report(route):
        calls.append((route.request.method,route.request.url))
        if '/runs' in route.request.url:return route.fulfill(json={'items':[]})
        held.append(route)
    page.route('**/api/migration-projects/2/aws-permissions-report**',report)
    page.route('**/api/migration-projects/2/aws-permission-probes**',lambda route:route.fulfill(json={'items':[]}))
    page.select_option('#migration-project-select','2')
    button=page.locator('#migration-project-aws-permissions');button.click()
    page.wait_for_function("document.querySelector('#migration-project-aws-permissions').getAttribute('aria-busy')==='true'")
    page.evaluate('(language)=>setLanguage(language)',target)
    assert button.is_disabled() and button.inner_text()==page.evaluate("t('permissionReportRead.opening')")
    assert len(calls)==1 and len(held)==1
    if failure:
        held[0].fulfill(status=403,json={'detail':'Falhou'})
        page.locator('.notification-message').filter(has_text=page.evaluate(
            "t('permissionReportRead.error',{details:'Falhou'})")).wait_for()
        page.evaluate('(language)=>setLanguage(language)',initial)
        page.locator('.notification-message').filter(has_text=page.evaluate(
            "t('permissionReportRead.error',{details:'Falhou'})")).wait_for()
        assert page.locator('#project-aws-permissions-modal').is_hidden()
    else:
        held[0].fulfill(json={'project_id':2,'project_name':'Salvar','scope_changed_since_validation':False,
            'generated_at':'2026-12-25T12:00:00Z','connections':[],'sources':[]})
        page.locator('#project-aws-permissions-modal').wait_for(state='visible')
    page.wait_for_function("document.querySelector('#migration-project-aws-permissions').getAttribute('aria-busy')==='false'")
    assert button.is_enabled() and button.inner_text()==page.evaluate("t('Validar permissões AWS')")
    assert all(method=='GET' for method,_ in calls) and not errors


@pytest.mark.parametrize('initial,target',[('en','pt'),('pt','en')])
@pytest.mark.parametrize('partial',[False,True])
def test_complete_individual_permission_export_uses_live_locale_and_one_bounded_read(console,initial,target,partial):
    import csv
    import io
    page,_,errors,_,_=console
    page.evaluate("closeModal('#wave-configurations-modal');window.EventSource=undefined")
    page.evaluate('(language)=>setLanguage(language)',initial)
    calls=[];held=[]
    payload={'project_id':2,'project_name':'Salvar','no_history':False,
        'scope_changed_since_validation':False,'generated_at':'2026-12-25T12:00:00Z',
        'connections':[],'sources':[]}
    result={'items':[{'scope':'SOURCE','source_id':'9007199254740993','permission':'s3:GetObject',
        'prefix':'Salvar/Fechar','state':'COMPLETED','updated_at':'2026-12-25T12:34:56Z',
        'result':{'checks':[{'status':'PASSED','method':'REAL','resource':'s3://Salvar/Fechar',
          'evidence':{'message':'=Falhou;\n"literal"','aws_code':'AccessDenied','http_status':200,
            'request_id':'req-123','decision':'allowed'}}]}}],'more':partial}
    def report(route):
        calls.append((route.request.method,route.request.url))
        route.fulfill(json={'items':[]} if '/runs' in route.request.url else payload)
    def probes(route):
        calls.append((route.request.method,route.request.url))
        if held or getattr(probes,'opened',False):held.append(route)
        else:probes.opened=True;route.fulfill(json={'items':[]})
    page.route('**/api/migration-projects/2/aws-permissions-report**',report)
    page.route('**/api/migration-projects/2/aws-permission-probes**',probes)
    page.select_option('#migration-project-select','2')
    with page.expect_response('**/api/migration-projects/2/aws-permission-probes'):
        page.locator('#migration-project-aws-permissions').click()
    page.wait_for_function("!document.querySelector('#permission-report-history-more').disabled")
    before=len(calls)
    button=page.locator('#project-aws-permissions-individual-download')
    # The complete fixture displays an unhealthy-worker ribbon; exercise keyboard access.
    button.focus();button.press('Enter')
    page.wait_for_function("document.querySelector('#project-aws-permissions-individual-download').getAttribute('aria-busy')==='true'")
    page.evaluate('(language)=>setLanguage(language)',target)
    assert button.inner_text()==page.evaluate("t('permissionIndividualCsv.pending')")
    assert button.is_disabled() and len(calls)==before+1 and len(held)==1
    with page.expect_download() as downloaded:
        held[0].fulfill(json=result)
    data=Path(downloaded.value.path()).read_bytes()
    assert downloaded.value.suggested_filename=='raijin-permissoes-individuais-2.csv'
    assert data.startswith(b'\xef\xbb\xbf')
    rows=list(csv.reader(io.StringIO(data.decode('utf-8-sig')),delimiter=';'))
    assert len(rows)==2 and all(len(row)==14 for row in rows)
    assert rows[0]==page.evaluate("""['scope','sourceId','permission','prefix','state','result','method',
        'resource','awsCode','http','requestId','decision','evidence','updatedAt'].map(key=>RaijinPermissionIndividualCsv.text(key))""")
    assert rows[1][:5]==['SOURCE','9007199254740993','s3:GetObject','Salvar/Fechar','COMPLETED']
    assert rows[1][5:13]==['PASSED','REAL','s3://Salvar/Fechar','AccessDenied','200','req-123','allowed',"'=Falhou;\n\"literal\""]
    assert rows[1][13]==page.evaluate("new Date('2026-12-25T12:34:56Z').toLocaleString(raijinLocale())")
    if partial:
        page.locator('.notification-message').filter(has_text=page.evaluate(
            "t('permissionIndividualCsv.limited',{limit:(1000).toLocaleString(raijinLocale())})")).wait_for()
        page.evaluate('(language)=>setLanguage(language)',initial)
        page.locator('.notification-message').filter(has_text=page.evaluate(
            "t('permissionIndividualCsv.limited',{limit:(1000).toLocaleString(raijinLocale())})")).wait_for()
    assert button.is_enabled() and len(calls)==before+1
    assert all(method=='GET' for method,_ in calls) and not errors


@pytest.mark.parametrize('initial,target',[('en','pt'),('pt','en')])
def test_complete_permission_tables_and_downloads_use_live_locale_without_rereads(console,initial,target):
    import csv
    import io
    page,_,errors,_,_=console
    page.evaluate("closeModal('#wave-configurations-modal');window.EventSource=undefined")
    page.evaluate('(language)=>setLanguage(language)',initial)
    reads=[]
    check={'scope':'SOURCE','scope_id':34,'probe_source_id':34,'permission':'s3:ListBucket',
        'capability':'Discovery remoto (prefixo Salvar/)','resource':'s3://Salvar/Fechar',
        'method':'REAL','status':'PASSED','validated_at':'2026-12-25T12:34:56Z',
        'evidence':{'message':'Falhou','aws_code':'AccessDenied','http_status':200,'decision':'allowed'},
        'probe_metadata':{'method':'REAL','may_cost':True,'effect':'READ'}}
    payload={'project_id':2,'project_name':'Salvar','no_history':False,
        'scope_changed_since_validation':False,'generated_at':'2026-12-25T12:00:00Z',
        'counts':{'PASSED':1},'ready':True,
        'connections':[{'connection_label':'Salvar','region':'us-east-1','control_bucket':'Fechar','checks':[]}],
        'sources':[{'source_id':34,'source_name':'Fechar','region':'us-east-1','checks':[check]}]}
    def report(route):
        reads.append(route.request.url)
        route.fulfill(json={'items':[]} if '/runs' in route.request.url else payload)
    def probes(route):
        reads.append(route.request.url);route.fulfill(json={'items':[]})
    page.route('**/api/migration-projects/2/aws-permissions-report**',report)
    page.route('**/api/migration-projects/2/aws-permission-probes**',probes)
    page.select_option('#migration-project-select','2')
    page.locator('#migration-project-aws-permissions').click()
    page.locator('#project-aws-permissions-content tbody tr').wait_for()
    page.wait_for_function("!document.querySelector('#permission-report-history-more').disabled")
    before=len(reads)
    page.evaluate('(language)=>setLanguage(language)',target)
    tables=page.locator('#project-aws-permissions-content table')
    assert tables.nth(1).locator('th').all_text_contents()==page.evaluate(
        "['capability','permission','resource','evidence','action','validatedAt'].map(key=>t('permissionReportTable.'+key))")
    row=tables.nth(1).locator('tbody tr').first
    assert row.locator('td').nth(3).inner_text()=='AWS: AccessDenied · HTTP 200 · IAM: allowed · Falhou'
    assert row.locator('td').nth(2).inner_text()=='s3://Salvar/Fechar'
    assert page.locator('h3[data-permission-source-index="0"]').inner_text()=='Fechar us-east-1'
    csv_button=page.locator('#project-aws-permissions-download')
    assert csv_button.inner_text()==page.evaluate("t('permissionReportTable.downloadCsv')")
    # The operational ribbon must not intercept pointer access to report controls.
    assert not page.locator('#alerts').is_visible()
    with page.expect_download() as downloaded:
        csv_button.click()
    rows=list(csv.reader(io.StringIO(Path(downloaded.value.path()).read_text(encoding='utf-8-sig')),delimiter=';'))
    assert len(rows)==2 and all(len(row)==12 for row in rows)
    assert rows[0][0]==page.evaluate("t('permissionReportTable.scope')")
    assert rows[1][1]=='Fechar · us-east-1' and rows[1][7]=='PASSED'
    assert rows[1][3]==page.evaluate("t('permissionReportTable.discovery',{prefix:'Salvar/'})")
    json_button=page.locator('#permission-report-download-json')
    assert json_button.inner_text()==page.evaluate("t('permissionReportTable.downloadJson')")
    with page.expect_download() as downloaded:
        json_button.focus();json_button.press('Enter')
    raw=json.loads(Path(downloaded.value.path()).read_text())
    assert raw['sources'][0]['source_name']=='Fechar'
    assert raw['sources'][0]['checks'][0]==check
    assert len(reads)==before and not errors


@pytest.mark.parametrize('initial,target',[('en','pt'),('pt','en')])
@pytest.mark.parametrize('intelligent',[False,True])
def test_complete_permission_certification_overview_keeps_facts_and_live_status(console,initial,target,intelligent):
    page,_,errors,_,_=console
    page.evaluate("""()=>{
      closeModal('#wave-configurations-modal');window.certificationStreams=[];
      window.EventSource=class extends EventTarget{
        constructor(path){super();this.path=String(path);
          if(this.path.includes('/aws-operational-certifications/'))certificationStreams.push(this);}
        close(){this.closed=true;}
      };
    }""")
    page.evaluate('(language)=>setLanguage(language)',initial)
    reads=[]
    wave={'existing_wave_id':765432,'source_id':34,'source_name':'Salvar','wave_name':'Fechar',
        'status':'RESTORING','eligible':True,'object_key':'Salvar/Fechar',
        'storage_class':'INTELLIGENT_TIERING' if intelligent else 'DEEP_ARCHIVE',
        'size_bytes':201853434,'restore_tier':'BULK','restore_days':3,
        'retention_applies':not intelligent,'batch_job_id':'Fechar','batch_job_status':'Active',
        'batch_report_key':'Salvar/Fechar.csv'}
    payload={'project_id':2,'project_name':'Salvar','no_history':False,
        'scope_changed_since_validation':False,'generated_at':'2026-12-25T12:00:00Z',
        'counts':{'PASSED':1234,'FAILED':0,'UNKNOWN':1},'ready':False,'sources':[],
        'note':'Prévia local: nenhuma permissão é confirmada até que o teste real seja executado.',
        'connections':[{'connection_label':'Salvar','region':'us-east-1','control_bucket':'control',
            'source_ids':[34],'checks':[],'restore_test':wave}]}
    def report(route):
        reads.append(route.request.url);route.fulfill(json={'items':[]} if '/runs' in route.request.url else payload)
    def probes(route):
        reads.append(route.request.url);route.fulfill(json={'items':[]})
    page.route('**/api/migration-projects/2/aws-permissions-report**',report)
    page.route('**/api/migration-projects/2/aws-permission-probes**',probes)
    page.select_option('#migration-project-select','2')
    page.locator('#migration-project-aws-permissions').click()
    detail=page.locator('[data-permission-certification-detail]');detail.wait_for()
    page.wait_for_function("!document.querySelector('#permission-report-history-more').disabled")
    page.evaluate("""()=>{
      const chain=document.querySelector('.permission-operational-chain');
      window.originalDetail=chain.querySelector('[data-permission-certification-detail]');
      window.originalTier=originalDetail.querySelector('.s3-tier-icon');
      window.originalStatus=chain.querySelector('.permission-wave-status');
      certificationStreams[0].dispatchEvent(new MessageEvent('certification',{
        data:JSON.stringify({certified:true,terminal:true})}));
      chain.querySelector('h4 .help').focus();
    }""")
    before=len(reads)
    page.evaluate('(language)=>setLanguage(language)',target)
    chain=page.locator('.permission-operational-chain')
    assert chain.locator('h4').inner_text().startswith(page.evaluate("t('permissionReportTable.chainTitle')"))
    assert detail.locator('code').all_text_contents()==['Salvar/Fechar','Fechar','Salvar/Fechar.csv']
    assert page.evaluate('originalDetail===document.querySelector("[data-permission-certification-detail]")')
    assert page.evaluate('originalTier===originalDetail.querySelector(".s3-tier-icon")')
    assert page.evaluate('originalStatus===document.querySelector(".permission-wave-status")')
    assert chain.locator('.permission-wave-status').inner_text()==page.evaluate("t('restoreCertificationUI.certified')")
    assert chain.locator('h4 .help').evaluate('node=>node===document.activeElement')
    key='retentionNotApplicable' if intelligent else 'retentionValue'
    assert page.evaluate('key=>t("permissionReportTable."+key,{days:"3"})',key) in detail.inner_text()
    popup=page.locator('#raijin-context-tooltip')
    assert ' '.join(popup.inner_text().split())==' '.join(page.evaluate("t('permissionReportTable.chainHelp')").split())
    assert page.locator('[data-permission-report-summary] b').inner_text()==page.evaluate("t('permissionReportTable.summaryPending')")
    assert len(reads)==before and not errors
    assert page.evaluate('certificationStreams.length')==1
    assert page.evaluate('certificationStreams[0].closed') is True


@pytest.mark.parametrize('initial,target',[('en','pt'),('pt','en')])
@pytest.mark.parametrize('method',['REAL','SIMULATED'])
def test_complete_permission_table_help_is_live_without_running_a_check(console,initial,target,method):
    page,_,errors,_,_=console
    page.evaluate("closeModal('#wave-configurations-modal');window.EventSource=undefined")
    page.evaluate('(language)=>setLanguage(language)',initial)
    calls=[]
    status='PASSED' if method=='REAL' else 'UNKNOWN'
    check={'scope':'CONNECTION','scope_id':5,'probe_source_id':34,
        'permission':'s3:GetBucketLocation','capability':'Configuração regional AWS',
        'resource':'arn:aws:s3:::Salvar','method':'DIRECT_SAFE_PROBE' if method=='REAL' else 'IAM_SIMULATION',
        'status':status,'validated_at':'2026-12-25T12:34:56Z',
        'evidence':{'message':'Falhou'},'probe_metadata':{'method':method,'effect':'READ',
            'may_cost':True,'requires_confirmation':False}}
    def report(route):
        calls.append((route.request.method,route.request.url))
        if '/runs' in route.request.url:return route.fulfill(json={'items':[]})
        route.fulfill(json={'project_id':2,'project_name':'Salvar','no_history':False,
            'scope_changed_since_validation':False,'generated_at':'2026-12-25T12:00:00Z','sources':[],
            'connections':[{'connection_id':5,'connection_label':'Salvar','region':'us-east-1',
                'source_ids':[34],'control_bucket':'Fechar','checks':[check]}]})
    def probes(route):
        calls.append((route.request.method,route.request.url));route.fulfill(json={'items':[]})
    page.route('**/api/migration-projects/2/aws-permissions-report**',report)
    page.route('**/api/migration-projects/2/aws-permission-probes**',probes)
    page.select_option('#migration-project-select','2')
    page.locator('#migration-project-aws-permissions').click()
    row=page.locator('#project-aws-permissions-content tbody tr').first;row.wait_for()
    page.wait_for_function("!document.querySelector('#permission-report-history-more').disabled")
    before=len(calls)
    permission_help=row.locator('.permission-help');permission_help.focus()
    page.evaluate('(language)=>setLanguage(language)',target)
    popup=page.locator('#raijin-context-tooltip')
    expected='s3:GetBucketLocation: '+page.evaluate("t('permissionReportTable.helpBucketRegion')")
    assert ' '.join(popup.inner_text().split())==' '.join(expected.split())
    assert row.locator('td').first.inner_text().startswith(page.evaluate("t('permissionReportTable.regionalConfig')"))
    assert row.locator('[data-permission-retry]').get_attribute('data-capability')=='Configuração regional AWS'
    key='probeReal' if method=='REAL' else 'probeSimulation'
    label=page.evaluate('key=>t("permissionReportTable."+key)',key)
    icon=next(item for item in row.locator('.permission-probe-icons .help').all()
              if item.get_attribute('aria-label')==label)
    icon.focus();page.evaluate('(language)=>setLanguage(language)',initial)
    assert icon.evaluate('node=>node===document.activeElement')
    assert icon.get_attribute('aria-label')==page.evaluate('key=>t("permissionReportTable."+key)',key)
    assert popup.inner_text()==page.evaluate('key=>t("permissionReportTable."+key+"Help")',key)
    led=row.locator('.permission-led')
    assert led.get_attribute('data-state')==('success' if method=='REAL' else 'muted')
    assert led.get_attribute('aria-label')==page.evaluate(
        'status=>t("permissionReportTable.resultLabel",{status})',status)
    assert row.locator('td').nth(3).inner_text()=='Falhou'
    assert row.locator('[title]:not([title=""])').count()==0
    assert len(calls)==before and all(method=='GET' for method,_ in calls) and not errors


@pytest.mark.parametrize('initial,target',[('en','pt'),('pt','en')])
@pytest.mark.parametrize('scope',[True,None])
def test_complete_permission_history_keeps_selection_warnings_and_saved_evidence(console,initial,target,scope):
    page,_,errors,_,_=console
    page.evaluate("closeModal('#wave-configurations-modal');window.EventSource=undefined")
    page.evaluate('(language)=>setLanguage(language)',initial)
    calls=[];held=[]
    check={'scope':'SOURCE','scope_id':34,'probe_source_id':34,'permission':'s3:ListBucket',
        'capability':'Discovery remoto (prefixo Salvar/)','resource':'s3://Salvar/Fechar',
        'method':'REAL','status':'FAILED','evidence':{'message':'Falhou'},
        'probe_metadata':{'method':'REAL','effect':'READ','may_cost':True}}
    payload={'project_id':2,'project_name':'Salvar','no_history':False,
        'scope_changed_since_validation':False,'generated_at':'2026-12-25T12:00:00Z',
        'connections':[],'sources':[{'source_id':34,'source_name':'Fechar','region':'us-east-1','checks':[check]}]}
    def report(route):
        calls.append((route.request.method,route.request.url))
        if '/runs/7' in route.request.url:
            held.append(route);return
        if '/runs' in route.request.url:
            return route.fulfill(json={'items':[{'id':7,'generated_at':'2026-12-24T10:00:00Z'}]})
        route.fulfill(json=payload)
    def probes(route):
        calls.append((route.request.method,route.request.url));route.fulfill(json={'items':[]})
    page.route('**/api/migration-projects/2/aws-permissions-report**',report)
    page.route('**/api/migration-projects/2/aws-permission-probes**',probes)
    page.select_option('#migration-project-select','2')
    with page.expect_response('**/api/migration-projects/2/aws-permission-probes'):
        page.locator('#migration-project-aws-permissions').click()
    page.locator('#permission-report-history option[value="7"]').wait_for(state='attached')
    with page.expect_request('**/api/migration-projects/2/aws-permissions-report/runs/7'):
        page.select_option('#permission-report-history','7')
    page.wait_for_function("document.querySelector('#permission-report-history').disabled")
    before=len(calls)
    page.evaluate('(language)=>setLanguage(language)',target)
    choice=page.locator('#permission-report-history')
    assert choice.input_value()=='7' and choice.get_attribute('aria-busy')=='true'
    assert choice.get_attribute('data-popup-text')==page.evaluate("t('permissionHistoryUI.loadingRun')")
    assert len(calls)==before and len(held)==1
    held[0].fulfill(json={**payload,'historical':True,'report_run_id':7,
        'scope_changed_since_validation':scope,'generated_at':'2026-12-24T10:00:00Z'})
    page.locator('[data-permission-history-copy="historicalNotice"]').wait_for()
    page.wait_for_function("!document.querySelector('#permission-report-history-more').disabled")
    assert choice.input_value()=='7'
    before=len(calls)
    page.evaluate('(language)=>setLanguage(language)',initial)
    expected='#7 · '+page.evaluate("new Date('2026-12-24T10:00:00Z').toLocaleString(raijinLocale())")
    assert choice.locator('option[value="7"]').inner_text()==expected
    key='scopeChanged' if scope else 'scopeUnknown'
    warning=page.locator('[data-permission-history-copy="'+key+'"]')
    assert 'warning' in warning.get_attribute('class')
    warning_key=('A configuração local de conexões, sources, prefixos, regiões ou roles mudou após esta validação. Esta evidência não confirma o acesso atual; refaça os testes e regenere qualquer template IAM baixado antes da alteração.'
        if scope else 'Este relatório foi criado antes do controle de alterações de escopo. Não é possível confirmar se suas sources e roles continuam iguais; refaça os testes antes de considerar a evidência atual.')
    assert warning.inner_text()==page.evaluate('key=>t(key)',warning_key)
    assert page.locator('[data-permission-retry]').is_disabled()
    assert page.locator('#permission-report-download-json').is_enabled()
    assert page.locator('#project-aws-permissions-content table tbody tr').first.locator('td').nth(3).inner_text()=='Falhou'
    assert page.locator('#permission-report-history-more').is_hidden()
    assert len(calls)==before and all(method=='GET' for method,_ in calls) and not errors


def test_permission_report_language_switch_keeps_history_without_refetch(console):
    page, requests, errors, _, _ = console
    page.evaluate("closeModal('#wave-configurations-modal')")
    calls = []

    def report(route):
        calls.append(route.request.url)
        if '/runs' in route.request.url:
            return route.fulfill(json={'items': [{'id': 7, 'generated_at': '2026-12-23T10:00:00Z'}]})
        return route.fulfill(json={'project_id': 2, 'project_name': 'Test project',
                                   'scope_changed_since_validation': False, 'no_history': False,
                                   'generated_at': '2026-12-23T10:00:00Z',
                                   'connections': [], 'sources': []})

    page.route('**/api/migration-projects/2/aws-permissions-report**', report)
    page.select_option('#migration-project-select', '2')
    page.locator('#migration-project-aws-permissions').click()
    modal = page.locator('#project-aws-permissions-modal')
    modal.locator('#permission-report-history option[value="7"]').wait_for(state='attached')
    before = len(calls)
    page.evaluate("setLanguage('en')")
    modal.get_by_role('heading', name='AWS permissions report', exact=True).wait_for()
    assert modal.get_by_role('combobox', name='AWS validation history').count() == 1
    assert modal.get_by_role('button', name='Download JSON', exact=True).count() == 1
    assert modal.locator('#permission-report-history option[value="7"]').count() == 1
    assert len(calls) == before
    assert not any(item['method'] == 'POST' and 'aws-permission' in item['path'] for item in requests)
    page.evaluate("setLanguage('pt')")
    modal.get_by_role('heading', name='Relatório de permissões AWS', exact=True).wait_for()
    assert not errors


@pytest.fixture
def console(http_runtime, monkeypatch, request):
    pw=pytest.importorskip('playwright.sync_api')
    monkeypatch.setattr(m,'release_dynamic_restore_horizon',lambda *_a,**_k:pytest.fail('No global scheduling in creation'))
    with m.SessionLocal() as current:
        project=m.MigrationProject(id=2,name='Test project')
        connection=m.AwsConnection(label='test-connection',secret_ocid='test-secret',aws_account_id='123456789012',
            default_region='us-east-1',control_bucket='test-control')
        profile=m.AwsConnectionRegion(aws_connection=connection,aws_region='us-east-1',
            control_bucket='test-control',s3_addressing_style='auto',active=True)
        source=m.Source(id=34,name='test-source',s3_bucket='test-source',aws_region='us-east-1',
            destination_bucket='target',migration_project=project,status='DISCOVERED',discovery_generation=1,
            aws_connection=connection,aws_connection_region=profile,aws_bucket_region='us-east-1',
            aws_endpoint_snapshot_json=json.dumps(dict(sts_endpoint_url=None,s3_endpoint_url=None,
                s3control_endpoint_url=None,s3_addressing_style='auto',tls_ca_bundle_path=None)),
            discovery_inventory_objects=7654322,discovery_size_bytes=10**12,
            discovery_storage_classes_json=json.dumps([dict(storage_class='DEEP_ARCHIVE',bytes=10**12)]))
        current.add(source)
        current.flush()
        old=[m.ObjectRecord(source_id=34,object_key=f'existing-{i}',size_bytes=6,
            storage_class='DEEP_ARCHIVE',state=m.ObjectState.DISCOVERED) for i in range(2)]
        current.add_all(old)
        current.commit()
        run,config=imported(current,source,old)
        old_run=run.id
        for wave in current.scalars(select(m.Wave).where(m.Wave.pipeline_run_id==run.id)):
            wave.status='RESTORING';wave.batch_job_id=f'already-accepted-test-job-{wave.id}'
        run.status='IN_PROGRESS'
        source.discovery_generation=2
        current.add_all(m.ObjectRecord(source_id=34,object_key=f'next-{i:04d}',size_bytes=2*1024**3,etag='tag',
            storage_class='DEEP_ARCHIVE',state=m.ObjectState.DISCOVERED) for i in range(1288))
        current.commit()
    role=getattr(request,'param','OPERATOR')
    client=client_for(role)
    client.headers.pop('x-raijin-csrf-token')
    requests=[]
    controls={'hold_preview':False,'held':[], 'project_summary':None, 'project_summary_failures':0,
              'source_summary':None, 'source_summary_failures':0, 'source_summary_waits':0}
    with pw.sync_playwright() as p:
        browser=p.chromium.launch(headless=True,args=['--no-sandbox'])
        page=browser.new_page(viewport={'width':1440,'height':1000})
        page.set_default_timeout(10000)
        page.context.add_cookies([dict(name='raijin_csrf',value='csrf',url='http://raijin.test')])
        page.add_init_script("""window.testStreams=[];
          window.EventSource=class extends EventTarget{
            constructor(url){super();this.url=url;testStreams.push(this)}
            close(){this.closed=true}
          };""")
        errors=[]
        page.on('pageerror',lambda e:errors.append(str(e)))
        def route(r):
            url=urlsplit(r.request.url)
            path=url.path
            if path=='/':return r.fulfill(body=m.dashboard().body,content_type='text/html')
            if path.startswith('/static/'):
                file=ROOT/'app'/path.lstrip('/')
                if file.is_file():return r.fulfill(body=file.read_bytes(),content_type={
                    '.js':'application/javascript','.css':'text/css','.json':'application/json'
                }.get(file.suffix,'application/octet-stream'))
                return r.fulfill(status=404)
            method=r.request.method
            requests.append(dict(method=method,path=path,body=r.request.post_data))
            if path=='/api/migration-projects/2/summary' and controls['project_summary_failures']:
                controls['project_summary_failures']-=1
                return r.fulfill(status=503,json={'detail':'temporariamente indisponível'})
            if path=='/api/migration-projects/2/summary' and controls['project_summary'] is not None:
                return r.fulfill(json=controls['project_summary'])
            if path=='/api/sources/34/summary' and controls['source_summary_waits']:
                controls['source_summary_waits']-=1
                return r.fulfill(status=202,json={'raijin_async_read':{'state':'WAITING','retry_after_seconds':5}},
                    headers={'X-Raijin-Async-State':'WAITING','Retry-After':'5','Cache-Control':'no-store'})
            if path=='/api/sources/34/summary' and controls['source_summary_failures']:
                controls['source_summary_failures']-=1
                return r.fulfill(status=503,json={'detail':'temporariamente indisponível'})
            if path=='/api/sources/34/summary' and controls['source_summary'] is not None:
                return r.fulfill(json=controls['source_summary'])
            if path.endswith('/prioritized-import/preview') and controls['hold_preview']:
                controls['held'].append(r)
                return
            core=path.startswith(('/api/sources','/api/express-import/')) or path in [
                '/api/admin/executive-automation/preview',
                '/api/auth/me','/api/settings','/api/global-aws-pricing/settings','/api/migration-projects','/api/maintenance']
            if core:
                headers={k:v for k,v in r.request.headers.items() if k in ['content-type','x-raijin-csrf-token']}
                response=client.request(method,path+('?' + url.query if url.query else ''),
                    content=r.request.post_data,headers=headers)
                requests[-1]['status']=response.status_code
                return r.fulfill(status=response.status_code,body=response.content,
                    headers={k:v for k,v in response.headers.items() if k.lower() in [
                        'content-type','x-raijin-error-code','x-raijin-read-state','etag']})
            if path=='/api/flight-board/availability':return r.fulfill(json=dict(available=False))
            if path in ['/api/events','/api/tasks','/api/aws-connections','/api/oci/buckets','/api/aws-secrets','/api/admin/users','/api/admin/auth-audit']:
                return r.fulfill(json=[])
            return r.fulfill(json={})
        page.route('**/*',route)
        page.goto('http://raijin.test/?view=migrations&source=34')
        page.wait_for_function("role => window.raijinConsoleRole===role&&window.raijinWaveCreationState&&window.raijinMissingImports",arg=role)
        page.wait_for_function("document.querySelector('#view-migrations.active')!==null")
        page.wait_for_function("String(selectedSource)==='34'")
        page.locator('#source-action-menu > summary').click()
        page.locator('#wave-configure-open').click()
        page.locator('#wave-configuration-new').click()
        assert page.locator('#wave-creation-method').input_value()=='dynamic'
        page.check('#pipeline-filter-enabled')
        page.select_option('#pipeline-filter-type','objects')
        yield page,requests,errors,old_run,controls
        browser.close()
    client.close()


@pytest.mark.parametrize('console',['ADMIN'],indirect=True)
def test_p0_import_admin_confirms_and_revokes(console):
    page, requests, errors, _, _ = console
    page.set_default_timeout(7000)
    note = 'Prioridade <img src=x> & revisão'
    page.fill('#dynamic-wave-description', note)
    with m.SessionLocal.begin() as db:
        db.get(m.RuntimeSettings, 1).continuous_transfer_drain_requested = False
    page.locator('#import-pipeline-priority').select_option('0')
    page.locator('#pipeline-identity .p0-crown').wait_for()
    assert page.input_value('#dynamic-restore-tier') == 'BULK'
    upload(page)
    page.click('#wave-create-submit')
    page.locator('#confirm-modal-message').get_by_text('Autorizar P0',exact=False).wait_for()
    page.evaluate("finishConfirmation(false)")
    assert not any(r['path'].endswith('/waves/import-pipeline') for r in requests)
    page.evaluate("setLanguage('en')")
    page.click('#wave-create-submit')
    page.locator('#confirm-modal-message').get_by_text('Authorize P0',exact=False).wait_for()
    with page.expect_response('**/waves/import-pipeline') as saved:
        page.click('#confirm-modal-submit')
    assert saved.value.ok, saved.value.text()
    assert saved.value.request.post_data_json['description'] == note
    page.locator('[data-p0-action="revoke"]').wait_for()
    listing = page.locator('#wave-configurations-list')
    assert 'Express priority' in listing.locator('.p0-crown').first.get_attribute('aria-label')
    with m.SessionLocal.begin() as db:
        db.execute(m.express_import.approvals.update().values(hold_reason='AWAITING_CAPACITY'))
    from app import express_monitor
    assert express_monitor.advance(m.SessionLocal.kw['bind'])
    page.evaluate("loadWaveConfigurations()")
    listing.get_by_text('On hold: Waiting for capacity for the next wave').wait_for()
    assert 'OCI receipts' in listing.locator('.p0-progress').inner_text()
    page.evaluate("setLanguage('pt')")
    listing.get_by_text('Em espera: Aguardando capacidade para a próxima wave').wait_for()
    assert 'Recibos OCI' in listing.locator('.p0-progress').inner_text()
    assert 'AWAITING_CAPACITY' not in listing.inner_text()
    page.evaluate("setLanguage('en')")
    listing.get_by_text('View parameters', exact=True).first.click()
    modal = page.locator('#wave-configuration-parameters-modal')
    assert modal.locator('dd[data-wave-description]').first.inner_text() == note
    assert not modal.locator('dd[data-wave-description] img').count()
    page.keyboard.press('Escape')
    page.locator('[data-p0-action="revoke"]').click()
    page.click('#confirm-modal-submit')
    page.locator('#wave-configurations-list').get_by_text('Authorization revoked',exact=False).wait_for()
    assert listing.locator('.p0-crown').count() == 1
    assert not errors
    with m.SessionLocal() as db:
        assert db.scalar(select(m.express_import.approvals.c.revoked_at))
        assert not db.scalar(select(m.Wave.id).where(m.Wave.planner_mode == 'P0_IMPORT'))


def test_p0_import_priority_is_preview_only_in_both_languages(console):
    page, requests, errors, _, _ = console
    priority = page.locator('#import-pipeline-priority')
    assert priority.input_value() == 'source'
    priority.select_option('0')
    upload(page)
    assert page.evaluate("importPipelinePayload().pipeline_priority") == 0
    notice = page.locator('#wave-creation-readiness')
    notice.get_by_text('P0 disponível apenas', exact=False).wait_for()
    preview = page.locator('#import-pipeline-wave-preview')
    assert 'Versões e destinos (10 de 1.288)' in preview.inner_text()
    assert page.locator('#wave-create-submit').is_disabled()
    page.evaluate("setLanguage('en')")
    assert priority.input_value() == '0'
    assert 'preview only' in notice.inner_text()
    assert 'Versions and destinations (10 of 1,288)' in preview.inner_text()
    assert 'OCI bucket: target' in preview.inner_text()
    assert 'Pipeline priority' in page.locator('#import-priority-label').inner_text()
    page.select_option('#pipeline-filter-type', 'prefixes')
    page.select_option('#pipeline-filter-type', 'objects')
    assert priority.input_value() == '0'
    assert page.evaluate("importPipelinePayload().pipeline_priority") == 0
    assert not errors
    assert not any(r['path'].endswith('/waves/import-pipeline') for r in requests)


def test_source_wave_statistics_switch_languages_without_inventory_reads(console):
    from app import source_wave_statistics
    page, requests, errors, _, _ = console
    panel = page.locator("#waves")
    panel.locator(".sw-table").wait_for(state="attached")
    assert "—" in panel.locator(".wave-progress-cell").first.inner_text()
    with m.SessionLocal() as session:
        wave = session.scalar(select(m.Wave).order_by(m.Wave.id.desc()))
        wave.planner_mode = 'P0_IMPORT'
        config = session.get(m.WaveCreationConfiguration, wave.creation_configuration_id)
        config.parameters_json = json.dumps(dict(json.loads(config.parameters_json),
            description='Source <b>description</b>'))
        obj = session.scalar(select(m.ObjectRecord).where(m.ObjectRecord.wave_id == wave.id))
        obj.state = "TRANSFERRED"
        session.commit()
        source_wave_statistics.advance(session.get_bind())
    page.evaluate("loadWaves()")
    for language, label, text in [("en","Files","Total Raiju work"), ("pt","Arquivos","Trabalho acumulado")]:
        page.evaluate("language=>setLanguage(language)",language)
        assert panel.locator("th").nth(4).inner_text().strip() == label
        assert "%" in panel.locator(".wave-progress-cell").first.inner_text()
        assert panel.locator(".wave-pause-action").count()
        assert ('Configuration #' if language == 'en' else 'Configuração #') in (
            panel.locator('.sw-table .p0-crown').first.get_attribute('data-popup-text'))
        popup = panel.locator("td .help[data-popup-text]").first.get_attribute("data-popup-text")
        assert text in popup and "Source <b>description</b>" in popup
    page.evaluate("""() => {
        const panel=document.querySelector('#waves');
        const {key, rows}=panel.sourceWavePage;
        const missing={...rows[0],statistics:'PENDING',status:'PAUSED'};
        window.RaijinSourceWaves.update(panel,key,[missing]);
    }""")
    assert "Dados anteriores" in panel.inner_text()
    assert "%" in panel.locator(".wave-progress-cell").first.inner_text()
    assert panel.locator("tbody tr").first.get_attribute("data-wave-status") == "PAUSED"
    page.evaluate("""() => {
        const panel=document.querySelector('#waves');
        const {key,rows}=panel.sourceWavePage;
        window.RaijinSourceWaves.update(panel,key+'-other',[{...rows[0],statistics:'PENDING'}]);
    }""")
    assert panel.locator(".wave-progress-cell").first.inner_text() == "—"
    assert not any("automatic_totals" in str(request) for request in requests)
    assert not errors


def test_pipeline_description_survives_filter_and_language_changes(console):
    page, _, errors, _, _ = console
    page.set_default_timeout(5000)
    field = page.locator('#dynamic-wave-description')
    row = page.locator('#dynamic-wave-form .wave-description-field')
    page.uncheck('#pipeline-filter-enabled')
    field.fill('Nome')
    for lang, label, phrase in [('pt', 'Descrição', 'até 500 caracteres'),
                                ('en', 'Description', 'up to 500 characters')]:
        page.evaluate(f"setLanguage('{lang}')")
        assert field.get_attribute('aria-label') == label
        row.locator('.help').hover()
        assert phrase in page.locator('#raijin-context-tooltip').inner_text()
        for mode in [None, '', 'prefixes', 'objects', None]:
            page.set_checked('#pipeline-filter-enabled', mode is not None)
            if mode:
                page.select_option('#pipeline-filter-type', mode)
            assert field.is_visible() and field.input_value() == 'Nome'
            assert page.locator('#wave-creation-card .wave-description-field:visible').count() == 1
            assert page.evaluate("""() => {
                const box = id => document.getElementById(id).getBoundingClientRect();
                const field = box('dynamic-wave-description');
                return field.top >= box('dynamic-transfer-release-policy').bottom &&
                       field.bottom <= box('pipeline-filter-enabled').top &&
                       field.right < box('import-pipeline-priority').left &&
                       Math.abs(field.bottom - box('import-pipeline-priority').bottom) < 2;
            }""")
    assert not errors


def test_wave_configuration_language_preserves_history_and_draft(console):
    page, requests, errors, _, _ = console
    page.set_default_timeout(7000)
    page.evaluate("setLanguage('en')")
    listing = page.locator('#wave-configurations-list')
    listing.get_by_text('View parameters', exact=True).first.wait_for()
    assert 'Continuous pipeline from file import' in listing.inner_text()
    assert 'Created:' in listing.inner_text() and 'Files:' in listing.inner_text()
    assert 'Cadastro:' not in listing.inner_text()
    page.select_option('#pipeline-filter-type', 'prefixes')
    page.locator('#pipeline-key').fill('draft/')
    page.locator('#pipeline-add').focus()
    tip = page.locator('#raijin-button-tooltip')
    tip.get_by_text('Add prefix', exact=True).wait_for()
    assert 'to the list for validation' in tip.inner_text()
    page.locator('#dynamic-wave-form label:has(#dynamic-wave-size) .help').hover()
    assert '10 TB' in page.locator('#raijin-context-tooltip').inner_text()
    # The fixture's bucket discovery notification can cover the parameters link.
    for dismiss in page.locator('#notification-stack .notification-dismiss').all():
        dismiss.click()
    listing.get_by_text('View parameters', exact=True).first.click()
    modal = page.locator('#wave-configuration-parameters-modal')
    modal.get_by_text('Original settings', exact=True).click()
    modal.get_by_text('View waves and their settings', exact=True).click()
    history = modal.locator('details[data-configuration-waves]')
    history.get_by_text('Created at:', exact=False).first.wait_for()
    assert 'Maximum size per wave' in modal.inner_text()
    def calls():
        return [r['path'] for r in requests if '/wave-configurations' in r['path']]
    before = calls()
    page.evaluate("setLanguage('pt')")
    assert 'Parâmetros da configuração #' in modal.inner_text()
    assert 'Criada em:' in history.inner_text()
    assert modal.locator('details[open]').count() == 2
    page.evaluate("setLanguage('en')")
    assert 'Created at:' in history.inner_text()
    assert modal.locator('details[open]').count() == 2
    modal.get_by_role('button', name='Close').click()
    assert page.locator('#pipeline-key').input_value() == 'draft/'
    assert before == calls() and not errors

    page.route('**/api/sources/34/wave-configurations?*',
               lambda route: route.fulfill(json={'items': [], 'next_before_id': None}))
    page.evaluate('loadWaveConfigurations()')
    listing.get_by_text('No configurations saved for this source.', exact=True).wait_for()
    page.evaluate("setLanguage('pt')")
    listing.get_by_text('Nenhuma configuração cadastrada para esta source.', exact=True).wait_for()
    assert not errors


@pytest.mark.parametrize('detail,translated', [
    ('Configuration changed; refresh before editing', 'A configuração mudou. Atualize a lista antes de editar.'),
    ('Only continuous configurations with waves still to create can be edited',
     'Somente configurações contínuas com waves ainda a criar podem ser editadas.'),
    ('Wave configuration not found for this source', 'Configuração de wave não encontrada para esta source.'),
])
def test_wave_edit_conflict_switches_language_without_resubmitting(console, detail, translated):
    page, requests, errors, _, _ = console
    with m.SessionLocal() as session:
        source = session.get(m.Source, 34)
        files = list(session.scalars(select(m.ObjectRecord).where(
            m.ObjectRecord.source_id == 34, m.ObjectRecord.object_key.like('next-%')).limit(3)))
        _, configuration = imported(session, source, files, wave_name='Original')
        config_id = configuration.id
    page.evaluate('loadWaveConfigurations()')
    page.locator(f'[data-config-edit="{config_id}"]').click()
    field = page.locator('#wave-configuration-base-name')
    field.fill('Customer draft')
    writes = []
    def reject(route):
        writes.append(route.request.method)
        route.fulfill(status=409, json={'detail': detail})
    page.route(f'**/api/sources/34/wave-configurations/{config_id}', reject)
    page.get_by_role('button', name='Salvar configuração', exact=True).click()
    status = page.locator('#wave-configuration-save-status')
    status.get_by_text(translated, exact=False).wait_for()
    before = len(requests)
    page.evaluate("setLanguage('en')")
    assert detail in status.inner_text()
    page.evaluate("setLanguage('pt')")
    assert translated in status.inner_text()
    assert field.input_value() == 'Customer draft'
    assert writes == ['PUT'] and len(requests) == before and not errors


def test_edit_wave_base_name_translates_and_persists_through_real_api(console, monkeypatch):
    page, requests, errors, _, _ = console
    with m.SessionLocal() as session:
        source = session.get(m.Source, 34)
        files = list(session.scalars(select(m.ObjectRecord).where(
            m.ObjectRecord.source_id == 34, m.ObjectRecord.object_key.like('next-%')).limit(3)))
        _, configuration = imported(session, source, files, wave_name='Original', description='Original note')
        config_id = configuration.id
    with monkeypatch.context() as read:
        def unexpected_probe(*args):
            pytest.fail("Opening the list or preparing edits must not probe inventory")
        read.setattr(m.wave_configurations, 'remaining', unexpected_probe)
        page.evaluate('loadWaveConfigurations()')
        action = page.locator(f'[data-config-edit="{config_id}"]')
        assert action.inner_text() == 'Preparar alterações'
        action.click()
        assert 'Ao salvar' in page.locator('#wave-configuration-edit-context').inner_text()
    field = page.get_by_role('textbox', name='Nome base da wave', exact=True)
    assert field.input_value() == 'original'
    description = page.locator('#wave-configuration-description')
    assert description.input_value() == 'Original note'
    description.fill('New note')
    help_icon = page.locator('#wave-configuration-edit-form .field').first.locator('.help')
    help_icon.focus()
    tooltip = page.locator('#raijin-context-tooltip')
    assert 'sem reiniciar o contador' in tooltip.inner_text()

    field.fill('---')
    page.evaluate("setLanguage('en')")
    page.get_by_role('heading', name=f'Edit configuration #{config_id}').wait_for()
    assert 'When you save' in page.locator('#wave-configuration-edit-context').inner_text()
    field = page.get_by_role('textbox', name='Wave base name', exact=True)
    assert field.input_value() == '---' and field.get_attribute('placeholder') == 'Optional'
    help_icon.hover()
    assert 'without resetting the counter' in tooltip.inner_text()
    page.get_by_role('button', name='Save configuration', exact=True).click()
    status = page.locator('#wave-configuration-save-status')
    status.get_by_text('Enter a name of up to 64 characters', exact=False).wait_for()
    assert field.input_value() == '---'
    page.evaluate("setLanguage('pt')")
    assert 'Informe um nome de até 64 caracteres' in status.inner_text()
    page.evaluate("setLanguage('en')")
    assert 'Enter a name of up to 64 characters' in status.inner_text()

    field.fill('Genesys')
    page.get_by_role('button', name='Save configuration', exact=True).click()
    page.locator('#wave-configuration-editor').wait_for(state='hidden')
    writes = [r for r in requests if r['method'] == 'PUT' and r['path'].endswith(f'/wave-configurations/{config_id}')]
    assert [r['status'] for r in writes] == [422, 200]
    page.locator(f'[data-config-edit="{config_id}"]').click()
    assert field.input_value() == 'genesys'
    assert description.input_value() == 'New note'
    page.evaluate("setLanguage('pt')")
    page.get_by_role('heading', name=f'Editar configuração #{config_id}').wait_for()
    assert page.get_by_role('textbox', name='Nome base da wave', exact=True).input_value() == 'genesys'
    assert not errors


def test_incremental_configuration_and_manual_listing(console, monkeypatch):
    p, requests, errors, _, _ = console
    p.set_default_timeout(7000)
    p.uncheck('#pipeline-filter-enabled')
    assert p.locator('#incremental-option').is_hidden()
    monkeypatch.setattr(m.express_priority, 'PILOT_ENABLED', True)
    p.evaluate('loadWaveConfigurations()')
    p.check('#incremental-enabled')
    assert p.is_disabled('#dynamic-restore-days') and p.is_disabled('#dynamic-restore-tier')
    assert p.is_hidden('#pipeline-filter')
    p.fill('#dynamic-wave-description', 'Incremental note')
    assert p.is_disabled('#wave-create-submit')
    p.uncheck('#incremental-enabled')
    assert p.is_enabled('#dynamic-restore-days') and p.is_visible('#pipeline-filter')
    p.check('#incremental-enabled')
    assert p.input_value('#dynamic-wave-description') == 'Incremental note'
    p.fill('#incremental-prefix','s3://test-source/validated/')
    assert p.locator('#incremental-priority').input_value() == '0'
    p.click('#wave-create-submit')
    p.locator('[data-action="DISCOVER"][data-incremental]').wait_for()
    assert not any(r['path'].endswith('/waves/dynamic') for r in requests)
    with m.SessionLocal() as db:
        assert not db.scalar(select(m.DiscoveryJob.id))
        config = db.query(m.WaveCreationConfiguration).filter_by(mode=m.incremental_pipeline.MODE).one()
        assert 'Incremental note' in config.parameters_json
    p.locator('[data-action="DISCOVER"][data-incremental]').click()
    p.get_by_text('Listando prefixo',exact=True).wait_for()
    with m.SessionLocal() as db:
        job = db.scalars(select(m.DiscoveryJob)).one()
        assert (job.mode,job.checkpoint_prefix) == ('INCREMENTAL_PREFIX','validated/')
    # An already approved transfer does not authorize another discovery.
    monkeypatch.setattr(m.express_priority, 'APPROVED_BATCH', object())
    p.evaluate('loadWaveConfigurations()')
    assert p.locator('#incremental-option').is_hidden()
    assert not p.locator('[data-incremental]').count()
    listing = p.locator('#wave-configurations-list tr').filter(has_text='validated/')
    assert 'Somente consulta' in listing.inner_text()
    p.evaluate("setLanguage('en')")
    assert 'View only' in listing.inner_text()
    assert not p.locator('[data-incremental]').count()
    assert not errors


@pytest.mark.parametrize('console',['ADMIN'],indirect=True)
def test_settings_single_read_keeps_wave_draft_and_edits(console):
    p,requests,errors,_,_=console
    p.wait_for_function("!$('#settings-form button').disabled")
    assert len([r for r in requests if r['path']=='/api/settings'])==1
    p.evaluate("""()=>{
      window.settingsCalls=[];
      const original=api;
      api=(path,options)=>path==='/api/settings'?new Promise((resolve,reject)=>{
        settingsCalls.push({options,resolve,reject});
      }):original(path,options);
      $('#automatic-wave-size').value='9';
      window.loading=Promise.all([loadSettings(),loadSettings()]);
    }""")
    p.wait_for_function('settingsCalls.length===1')
    assert p.evaluate("settingsCalls[0].options.readTimeoutMs===0 && $('#settings-form button').disabled")
    p.evaluate("""async()=>{
      const input=$('#set-throughput');
      input.value='800';input.dispatchEvent(new Event('input',{bubbles:true}));
      const data=await (await fetch('/api/settings')).json();
      settingsCalls[0].resolve({...data,dynamic_restore_safety_seconds:0});
      await loading;
    }""")
    assert p.evaluate("$('#automatic-wave-size').value==='9' && $('#set-throughput').value==='800'")
    assert p.evaluate("$('#set-dynamic-safety-hours').value==='0'")
    p.evaluate("""()=>{
      window.saving=Promise.all([saveSettings(),saveSettings()]);
      $('#set-throughput').value='900';$('#set-throughput').dispatchEvent(new Event('input',{bubbles:true}));
    }""")
    assert p.evaluate("settingsCalls.length===2 && settingsCalls[1].options.method==='PUT'")
    assert p.evaluate('JSON.parse(settingsCalls[1].options.body).max_throughput_mbps')==800
    p.evaluate('settingsCalls[1].resolve(JSON.parse(settingsCalls[1].options.body))')
    p.evaluate('saving')
    assert p.evaluate("settingsCalls.length===2 && $('#set-throughput').value==='900'")
    p.evaluate('()=>{window.failed=loadSettings()}')
    p.wait_for_function('settingsCalls.length===3')
    p.evaluate('settingsCalls[2].resolve({max_throughput_mbps:0})')
    p.evaluate('failed')
    assert p.evaluate("$('#set-throughput').value==='900' && $('#settings-form button').disabled")
    assert p.evaluate("$('#settings-operational [role=status]').textContent.includes('Última confirmação')")
    assert not errors


def test_rediscovery_inventory_instructions_switch_as_complete_messages(console):
    page, requests, errors, _, _ = console
    page.evaluate("closeModal('#wave-configurations-modal');openDiscoveryModal()")
    modal=page.locator('#discovery-modal')
    assert 'use o S3 Inventory' in modal.locator('[data-discovery-copy=recommend]').inner_text()
    page.locator('#discovery-mode-file').check()
    manifest=modal.locator('#inventory-manifest-uri')
    manifest.fill('s3://test-bucket/report/manifest.json')
    writes=len([entry for entry in requests if entry['method']=='POST' and '/discovery' in entry['path']])
    page.evaluate("setLanguage('en')")
    assert 'reads the report parts directly from S3' in modal.locator('[data-discovery-copy=manifest]').inner_text()
    assert manifest.input_value() == 's3://test-bucket/report/manifest.json'
    assert page.locator('#discovery-mode-file').is_checked()
    assert len([entry for entry in requests if entry['method']=='POST' and '/discovery' in entry['path']]) == writes
    assert not errors


@pytest.mark.parametrize('console',['ADMIN'],indirect=True)
def test_settings_saves_only_the_requested_section(console):
    p,requests,errors,_,_=console
    p.wait_for_function("!$('#settings-form button').disabled")
    previous=p.evaluate("Number($('#set-throughput').value)")
    p.evaluate("""async()=>{
      const input=$('#set-throughput');
      input.value='750';input.dispatchEvent(new Event('input',{bubbles:true}));
      $('#set-cost-estimation').click();
      await saveSettings('cost');
    }""")
    writes=[r for r in requests if r['path']=='/api/settings' and r['method']=='PUT']
    assert len(writes)==1 and writes[0]['status']==200
    payload=json.loads(writes[0]['body'])
    assert payload['max_throughput_mbps']==previous
    assert p.evaluate("$('#set-throughput').value")== '750'
    p.evaluate("""async()=>{$('#set-cost-estimation').click();await saveSettings()}""")
    writes=[r for r in requests if r['path']=='/api/settings' and r['method']=='PUT']
    assert len(writes)==2 and writes[-1]['status']==200
    saved=json.loads(writes[-1]['body'])
    assert saved['max_throughput_mbps']==750
    assert saved['cost_estimation_enabled']==payload['cost_estimation_enabled']
    assert p.evaluate("$('#set-cost-estimation').checked")!=saved['cost_estimation_enabled']
    assert not errors


def test_wave_heads_and_history_share_one_independent_read_per_source(console):
    page, _requests, errors, _old, _controls = console
    page.wait_for_function("!waveRefreshFlight && $('#pipeline-history-card').getAttribute('aria-busy')!=='true'",timeout=5000)
    page.evaluate("""()=>{
      const original=window.api;
      window.historyCount=0;
      window.api=async(path,options)=>{
        if(path.includes('/pipeline-history?'))historyCount++;
        if(path.includes('/waves/heads?'))await new Promise(resolve=>window.releaseHeads=resolve);
        return original(path,options);
      };
      RaijinPanelReads.sourceTimings.start(34);
      window.joint=Promise.all([loadWaves(),loadPipelineHistory()]);
    }""")
    page.wait_for_function("window.releaseHeads && historyCount===1 && $('#pipeline-history-card').getAttribute('aria-busy')==='false'")
    page.evaluate('releaseHeads();joint')
    assert page.evaluate('historyCount') == 1
    samples=page.evaluate('RaijinPanelReads.sourceTimings.stop().samples')
    assert sorted(row['panel'] for row in samples)==['pipeline-history','waves/heads']
    assert all(row['attempts']==1 and row['outcome']=='ok' for row in samples)
    assert all(row['displayMs'] >= row['totalMs'] for row in samples)
    heads=next(row for row in samples if row['panel']=='waves/heads')
    assert sum(heads['waveStates'].values()) == page.evaluate("$('#waves').sourceWavePage.rows.length")
    assert not errors


def test_project_navigation_frees_both_slots_and_ignores_late_replies(console):
    page, _requests, errors, _old, _controls = console
    page.wait_for_function("document.querySelector('#migration-project-select option[value=\"2\"]')")
    page.evaluate("""()=>{
      document.querySelectorAll('.modal').forEach(node=>node.classList.add('hidden'));
      window.projectReads=[];
      const original=window.api;
      window.api=(path,options)=>path.startsWith('/api/migration-projects/2/summary?')||
        path.startsWith('/api/migration-projects/2/waves?')
        ?new Promise(resolve=>projectReads.push({path,resolve,signal:options.signal})):original(path,options);
      const select=document.querySelector('#migration-project-select');
      select.value='2';select.dispatchEvent(new Event('change',{bubbles:true}));
    }""")
    page.wait_for_function('projectReads.length===2')
    page.evaluate("showView('queue',{load:false})")
    assert page.evaluate('projectReads.every(r=>r.signal.aborted)')
    page.evaluate("""async()=>{
      await Promise.all([raijinRefreshProjectSummary(),raijinRefreshProjectWaves()]);
      showView('migrations',{load:false});
    }""")
    assert page.evaluate('projectReads.length')==2
    page.evaluate("showView('migrations')")
    page.wait_for_function('projectReads.length===4')
    page.evaluate("""()=>{
      window.reply=(read,name)=>read.resolve(read.path.includes('/waves?')
        ?{waves:[{id:64,name,source_name:'test-source',status:'RESTORED',objects:1,bytes:1}],sources:[],transfer_drain:{}}
        :{id:2,name,status:'READY',source_count:1,inventory:{objects:42},waves:{},completion:{},cost:{}});
      projectReads.slice(2).forEach(read=>reply(read,'current'));
    }""")
    page.wait_for_function("raijinSelectedProjectName==='current'&&document.querySelector('#migration-project-waves').textContent.includes('current')")
    page.evaluate("projectReads.slice(0,2).forEach(read=>reply(read,'obsolete'))")
    page.evaluate("new Promise(resolve=>requestAnimationFrame(()=>resolve(true)))")
    assert page.evaluate("raijinSelectedProjectName")=='current'
    assert 'obsolete' not in page.locator('#migration-project-waves').inner_text()
    assert page.evaluate('projectReads.length')==4
    assert not errors


def test_queue_navigation_discards_late_transfer_reply_after_return(console):
    page, _requests, errors, _old, _controls = console
    page.evaluate("""()=>{
      document.querySelectorAll('.modal').forEach(node=>node.classList.add('hidden'));
      window.laneReads=[];window.laneRenders=[];
      const original=window.api,render=renderTransferQueue;
      window.api=(path,options)=>path==='/api/transfer-queue'
        ?new Promise(resolve=>laneReads.push({resolve,signal:options.signal})):original(path,options);
      renderTransferQueue=(queue,...args)=>{
        if(queue.marker)laneRenders.push(queue.marker);
        return render(queue,...args);
      };
      showView('queue');
    }""")
    page.wait_for_function('laneReads.length===1')
    page.evaluate("showView('migrations',{load:false})")
    assert page.evaluate('laneReads[0].signal.aborted')
    page.evaluate("showView('queue')")
    page.wait_for_function('laneReads.length===2')
    page.evaluate("laneReads[1].resolve({marker:'new',project_id:null,waves:[],continuous_lane:{available_items:9}})")
    page.wait_for_function("laneRenders.includes('new')")
    page.evaluate("laneReads[0].resolve({marker:'old',project_id:null,waves:[],continuous_lane:{available_items:8}})")
    page.evaluate('new Promise(resolve=>requestAnimationFrame(()=>resolve(true)))')
    assert page.evaluate('laneRenders') == ['new']
    assert not errors


@pytest.mark.parametrize('console',['OPERATOR','ADMIN'],indirect=True)
def test_settings_menu_by_role(console):
    p,requests,errors,_,_=console
    p.evaluate("closeModal('#wave-configurations-modal')")
    operator=p.evaluate("raijinConsoleRole==='OPERATOR'")
    p.locator('#settings-menu-trigger').click()
    items=p.locator('#settings-menu-options button:visible strong').all_text_contents()
    shared = {'AWS', 'OCI', 'Logs', 'Auditoria', 'Automação', 'Exportações CSV'}
    admin_only = {'Usuários', 'Operacional', 'Geral', 'Atualização', 'Backup', 'Manutenção'}
    assert set(items) == (shared if operator else shared | admin_only), items
    if operator:
        p.evaluate("""() => {
          for (const section of ['console-users-section','settings-operational','console-general-section',
                                 'console-update-section','console-maintenance-section'])
            openSettingsSection(section);
        }""")
        assert not p.locator('#settings-topic-modal').is_visible()
        p.locator('#settings-menu-options button:visible').filter(has_text='Auditoria').first.press('Enter')
        p.locator('#console-auth-audit table').wait_for()
        p.evaluate("openSettingsSection('settings-aws')")
        p.wait_for_function("!$('#settings-form button').disabled")
        p.evaluate("async()=>{ $('#set-cost-estimation').click();await saveSettings('cost') }")
        writes=[r for r in requests if r['method']=='PUT']
        assert writes[-1]['path']=='/api/global-aws-pricing/settings' and writes[-1]['status']==200
        assert not [r for r in requests if r['path'] in ('/api/admin/updates','/api/admin/users','/api/admin/web-bind')]
    assert not errors


def test_restore_opens_source_across_projects_without_waiting_for_report(console):
    p,requests,errors,_,controls=console
    controls['source_summary']=dict(source_id=34,objects=7654,bytes=1024,object_states={},
        discovery=dict(status='DISCOVERED'),pipeline=dict(status='NOT_STARTED'))
    p.evaluate("""()=>{
      closeModal('#wave-configurations-modal');
      showView('queue',{load:false});
      const projects=$('#migration-project-select');
      projects.add(new Option('Previous','77'));
      projects.value='77';
      projects.dispatchEvent(new Event('change'));
      apiReadCache.clear();
      window.raijinMonitorWave=id=>({wave_id:id,source_id:34,project_name:'Test project',source_name:'test-source'});
      const original=api;
      window.api=(path,options)=>path==='/api/transfer-queue'||path==='/api/waves/130/report'
        ?new Promise(()=>{}):original(path,options);
      void showQueuedRestore(130);
    }""")
    button=p.locator('#restore-open-source')
    assert button.inner_text()=='Ir para a origem'
    button.click()
    assert not p.locator('#wave-restore-modal').is_visible()
    assert p.locator('#view-migrations').is_visible()
    assert p.locator('#migration-project-select').input_value()=='2'
    assert p.locator('#source-select').input_value()=='34'
    assert p.evaluate("['view','project','source'].map(k=>new URLSearchParams(location.search).get(k))")==['migrations','2','34']
    p.locator('#source-summary').get_by_text('Objetos: 7.654').wait_for()
    assert 'test-source' in p.locator('#source-select-trigger').inner_text()
    assert not errors


def test_restore_navigation_is_cancelled_on_close(console):
    p,_,errors,_,_=console
    p.evaluate("""()=>{
      closeModal('#wave-configurations-modal');
      showView('queue',{load:false});
      window.raijinMonitorWave=id=>({wave_id:id,source_id:999});
      window.loadSources=()=>new Promise(resolve=>window.releaseSources=resolve);
      window.api=()=>new Promise(()=>{});
      void showQueuedRestore(130);
    }""")
    p.locator('#restore-open-source').click()
    p.locator('#wave-restore-modal .modal-close').click()
    p.evaluate("()=>{sources.push({id:999,migration_project_id:2});releaseSources()}")
    assert p.locator('#view-queue').is_visible()
    assert p.evaluate("String(selectedSource)")=='34'
    assert not errors


@pytest.mark.parametrize('initial,target',[('en','pt'),('pt','en')])
def test_restore_source_navigation_error_is_live_without_another_lookup(console,initial,target):
    page,_,errors,_,_=console
    page.evaluate('(language)=>setLanguage(language)',initial)
    page.evaluate("""()=>{
      closeModal('#wave-configurations-modal');
      showView('queue',{load:false});
      window.navigationSourceReads=0;
      window.raijinMonitorWave=id=>({wave_id:id,source_id:999});
      window.loadSources=()=>{
        navigationSourceReads++;
        return new Promise(resolve=>window.finishNavigationSources=resolve);
      };
      const original=window.api;
      window.api=(path,options)=>path==='/api/transfer-queue'||path==='/api/waves/130/report'
        ?new Promise(()=>{}):original(path,options);
      void showQueuedRestore(130);
    }""")
    button=page.locator('#restore-open-source')
    button.click()
    page.wait_for_function('typeof finishNavigationSources==="function"')
    page.evaluate('(language)=>setLanguage(language)',target)
    assert button.is_disabled()
    assert button.inner_text()==page.evaluate("t('queuedRestore.opening')")
    page.evaluate('finishNavigationSources()')
    candidate=page.locator('#notification-stack .notification-message').filter(
        has_text=page.evaluate("t('queuedRestore.sourceUnavailable')")).last
    candidate.wait_for()
    message=candidate.element_handle()
    assert message is not None
    assert message.inner_text()==page.evaluate("t('queuedRestore.sourceUnavailable')")
    page.evaluate('(language)=>setLanguage(language)',initial)
    assert message.inner_text()==page.evaluate("t('queuedRestore.sourceUnavailable')")
    assert page.evaluate('navigationSourceReads')==1
    assert page.evaluate('String(selectedSource)')=='34'
    assert not errors


def test_queue_restore_detail_opens_before_report_and_cancels_stale_wave(console):
    p,_requests,errors,_old,_controls=console
    p.evaluate("""()=>{
      const original=window.api;
      window.detailReads=[];
      window.api=(path,options)=>{
        if(path==='/api/transfer-queue'||/^\\/api\\/waves\\/\\d+\\/report$/.test(path))
          return new Promise(resolve=>detailReads.push({path,options,resolve}));
        return original(path,options);
      };
      void showQueuedRestore(118); void showQueuedRestore(118);
    }""")
    modal=p.locator('#wave-restore-modal')
    assert modal.is_visible()
    p.wait_for_function('detailReads.length===2')
    assert p.evaluate('detailReads.every(r=>r.options.managedRead&&r.options.globalRead)')
    p.evaluate("detailReads[0].resolve({waves:[{wave_id:118,wave_name:'first-wave',project_name:'A <B>',source_name:'S',task_state:'RUNNING',restore:{last_error:'graceful shutdown'}}]})")
    p.wait_for_function("document.querySelector('#queued-restore-identity').innerText.includes('first-wave')")
    assert 'Projeto: A <B>' in modal.inner_text()
    assert 'graceful shutdown' not in modal.inner_text()
    assert 'Batch job' not in modal.inner_text()
    p.evaluate("void showQueuedRestore(119)")
    p.wait_for_function("detailReads.length===4")
    assert p.evaluate('detailReads[1].options.signal.aborted')
    p.evaluate("""()=>{
      detailReads[1].resolve({wave_id:118,restore_attempts:[{id:777}]});
      detailReads[3].resolve({wave_id:119,restore_attempts:[{id:888}],polling:{method:'report-method',head_requests:3}});
    }""")
    p.locator('#queued-restore-report summary').click()
    assert '#888' in modal.inner_text()
    assert 'first-wave' not in modal.inner_text() and '#777' not in modal.inner_text()
    assert 'report-method' in modal.inner_text()
    p.evaluate("detailReads[2].resolve({waves:[{wave_id:119,restore:{availability_polling:{method:'live-method',head_requests:4}}}]})")
    p.wait_for_function("document.querySelector('#queued-restore-live').innerText.includes('live-method')")
    assert 'report-method' not in modal.inner_text()
    p.evaluate("void showQueuedRestore(120)")
    p.wait_for_function("detailReads.length===6")
    p.keyboard.press('Escape')
    assert p.evaluate('detailReads.slice(4).every(r=>r.options.signal.aborted)')
    assert not modal.is_visible() and not errors
    p.evaluate("""()=>{
      window.raijinMonitorWave=()=>({wave_id:128,project_name:'P',source_name:'S',wave_name:'W',
        status:'TRANSFER_DRAINING',total_files:10,transferred_files:9,total_bytes:800,transferred_bytes:400});
      void showQueuedRestore(128);
    }""")
    p.wait_for_function('detailReads.length===8')
    p.evaluate("""()=>{
      detailReads[6].resolve({waves:[]});
      detailReads[7].resolve({wave_id:128,objects:10,restore_requirement:{required:false},
        restore_attempts:[],polling:{head_requests:0}});
    }""")
    modal.get_by_text('Restore AWS não necessário para esta wave.').wait_for(timeout=5000)
    assert 'Wave: (128) W' in modal.inner_text() and '9 / 10' in modal.inner_text()
    assert 'polling' not in modal.inner_text().lower() and 'Batch' not in modal.inner_text()
    assert not errors


def test_queue_restore_modal_distinguishes_pending_and_historical_expiry(console):
    page, _, errors, _, _ = console
    page.evaluate("""async ()=>{
      await setLanguage('en');
      closeModal('#wave-configurations-modal');
      apiReadCache.clear();
      const original=window.api;
      window.raijinMonitorWave=id=>({wave_id:id,expiry_clock:{has_restore:true,expires_at:'2026-12-29T00:00:00Z'}});
      window.api=(path,options)=>{
        if(path==='/api/transfer-queue')return Promise.resolve({waves:[]});
        if(path==='/api/waves/118/report')return Promise.resolve({
          wave_id:118,restore_attempts:[],restore_requirement:{required:true,archive_objects:2},
          restore_timing:{requested_at:'2026-12-24T00:00:00Z',requested_objects:2,available_objects:2,
            last_available_at:'2026-12-25T00:00:00Z',restore_elapsed_seconds:86400,
            earliest_expiry_at:'2026-12-28T00:00:00Z',latest_expiry_at:'2026-12-29T00:00:00Z'}});
        return original(path,options);
      };
      return showQueuedRestore(118);
    }""")
    modal=page.locator('#wave-restore-modal')
    date=lambda day: page.evaluate("day=>new Date('2026-12-'+day+'T00:00:00Z').toLocaleString(raijinLocale())",day)
    assert 'Restore requested: '+date(24) in modal.inner_text()
    assert 'Restore completed (observed by Raijin): '+date(25) in modal.inner_text()
    assert 'First confirmed expiration in the wave: '+date(28) in modal.inner_text()
    assert 'Next expiration for undelivered files: '+date(29) in modal.inner_text()
    page.evaluate("setLanguage('pt')")
    assert 'Restore concluído (observado pelo Raijin): '+date(25) in modal.inner_text()
    assert 'Última expiração confirmada da wave: '+date(29) in modal.inner_text()
    assert not errors


def test_queued_restore_relocalizes_retained_details_without_new_reads(console):
    page, _, errors, _, _ = console
    page.evaluate("setLanguage('pt')")
    page.evaluate("""()=>{
      closeModal('#wave-configurations-modal');
      apiReadCache.clear();
      window.detailReadCount=0;
      const original=window.api;
      window.api=(path,options)=>{
        if(path==='/api/transfer-queue'){
          detailReadCount++;
          return Promise.resolve({waves:[{wave_id:118,source_id:34,project_name:'A <B>',
            wave_name:'test-wave',status:'RESTORING',total_files:2000,transferred_files:1000,
            restore:{requested_objects:2000,available_objects:1000,
              availability_polling:{head_requests:1000,last_checked_objects:1000}}}]});
        }
        if(path==='/api/waves/118/report'){
          detailReadCount++;
          return new Promise(resolve=>window.resolveRestoreReport=resolve);
        }
        return original(path,options);
      };
      void showQueuedRestore(118);
    }""")
    modal=page.locator('#wave-restore-modal')
    page.wait_for_function('typeof resolveRestoreReport==="function"')
    page.locator('#queued-restore-live .metric').first.wait_for()
    assert 'Arquivos transferidos' in modal.inner_text(), (modal.inner_text(),errors)
    reads=page.evaluate('detailReadCount')
    assert reads>=2
    page.evaluate("setLanguage('en')")
    assert modal.get_by_role('heading',name='Restore monitoring — wave #118').is_visible()
    assert modal.get_by_role('button',name='Go to source').is_enabled()
    assert 'Project: A <B>' in modal.inner_text()
    assert 'PARTIAL RESTORE: 1,000 / 2,000 AVAILABLE' in modal.inner_text()
    assert '1,000 request(s)' in modal.inner_text() and 'Preparing the report…' in modal.inner_text()
    page.evaluate("""()=>resolveRestoreReport({wave_id:118,objects:2000,storage_tiers:[
      {storage_class:'GLACIER',objects:500,bytes:573*1024**3,transferred_objects:500},
      {storage_class:'DEEP_ARCHIVE',objects:1000,bytes:1.75*1024**4,transferred_objects:500},
      {storage_class:'STANDARD',objects:500,bytes:234*1024**2,transferred_objects:0}],restore_attempts:[
      {id:12,submission:'ACCEPTED',succeeded:1000,expected:2000,failed:0}],
      restore_requirement:{required:true,archive_objects:2000},
      restore_timing:{requested_at:'2026-12-25T00:00:00Z',requested_objects:2000,available_objects:1000,
        last_available_at:'2026-12-25T03:00:00Z',restore_elapsed_seconds:10800}})""")
    summary=modal.locator('#queued-restore-attempts summary')
    summary.click()
    summary.focus()
    assert '1,000/2,000 accepted' in modal.inner_text()
    bars=modal.locator('.wave-tiers')
    assert bars.locator('thead th').all_text_contents()==['S3 tier','Files','Size','Files transferred within tier']
    assert bars.locator('tbody td:nth-child(2)').all_text_contents()==['500','1,000','500']
    assert bars.locator('tbody td:nth-child(3)').all_text_contents()==['573 GB','1.75 TB','234 MB']
    assert bars.locator('td span').all_text_contents()==['100%','50%','0%']
    assert bars.locator('td>div>div').evaluate_all("els=>els.map(el=>el.style.width)")==['100%','50%','0%']
    assert 'Restore completed (observed by Raijin): Not yet confirmed' in modal.inner_text()
    assert 'Restore time:' not in modal.inner_text()
    page.evaluate("setLanguage('pt')")
    assert 'Histórico de tentativas de restore (1)' in summary.inner_text()
    assert summary.evaluate("el=>el===document.activeElement && el.parentElement.open")
    assert '1.000/2.000 aceitos' in modal.inner_text()
    assert 'Arquivos transferidos no tier' in bars.inner_text()
    assert bars.locator('thead th').all_text_contents()[1:3]==['Arquivos','Tamanho']
    assert bars.locator('tbody td:nth-child(2)').all_text_contents()==['500','1.000','500']
    assert bars.locator('tbody td:nth-child(3)').all_text_contents()==['573 GB','1,75 TB','234 MB']
    assert bars.locator('tbody tr').count()==3
    assert 'Restore concluído (observado pelo Raijin): Ainda não confirmado' in modal.inner_text()
    assert page.evaluate('detailReadCount')==reads
    icon=bars.locator('.s3-tier-icon').first
    icon.focus()
    page.evaluate("window.retainedRestoreTiers=document.querySelector('#queued-restore-report .wave-tiers')")
    for locale,label in [('en','Files:'),('pt','Arquivos:')]:
        page.evaluate('(locale)=>setLanguage(locale)',locale)
        assert bars.evaluate('(node)=>node===retainedRestoreTiers')
        assert icon.evaluate('(node)=>node===document.activeElement')
        assert label in icon.get_attribute('data-rich-help')
        assert label in page.locator('#raijin-context-tooltip').inner_text()
        assert page.evaluate('detailReadCount')==reads
    for width in (1080,390):
        page.set_viewport_size({'width':width,'height':850})
        assert bars.evaluate('el=>el.querySelector("table").offsetWidth<=el.clientWidth+1')
        assert bars.locator('tbody td:last-child>div').first.evaluate('el=>el.clientWidth>=60')
    assert page.evaluate("""()=>{
      const container=document.createElement('div');
      raijinRestoreTierProgress(container,{objects:2,storage_tiers:[
        {storage_class:'STANDARD',objects:1,bytes:0,transferred_objects:0},
        {storage_class:'GLACIER',objects:1,transferred_objects:0}]});
      return Array.from(container.querySelectorAll('tbody td:nth-child(3)'),cell=>cell.textContent);
    }""")==['0 B','—']
    assert not errors


def test_signed_failure_page_language_switch_keeps_actual_report_and_download(console):
    page,_,errors,_,_=console
    page.evaluate("""async () => {
      closeModal('#wave-configurations-modal');apiReadCache.clear();window.failureReportReads=0;
      const original=window.api,ref='reference.'+'a'.repeat(64);
      window.api=(path,options)=>{
        if(path.split('?')[0]==='/api/waves/64/report'){
          failureReportReads++;
          return Promise.resolve({wave_id:64,status:'TRANSFER_DRAINING',objects:1,bytes:100,
            object_states:{COPY_FAILED:1},tasks:[],restore_attempts:[],
            integrity:{verified:0,failed:0,pending:1},
            object_sample:{reference:'APPLIED_REPORT_SAMPLE',order:'OBJECT_ID_ASC',total:1,
              limit:20,offset:0,items:[]},
            failure_pages:{protocol:2,wave_id:64,generation:'c'.repeat(32),source_version:44,
              sampled_at:'2026-12-04T03:00:00+00:00',sample_size:1,group_count:1,limit:5,next:null},
            transfer_failure_evidence:[{representative_id:12,objects:1,sample_queue_item_ids:[12],
              signature:'b'.repeat(64),complete:false,evidence:{message:'Private <literal>'},
              evidence_file:{cursor:ref,filename:'wave-64-failure-12.json',
                size_bytes:'9223372036854775807',media_type:'application/json'}}]});
        }
        return original(path,options);
      };
      await report(64);
    }""")
    panel=page.locator('.wave-report-failure-pages')
    panel.wait_for(state='attached')
    page.locator('.wave-error-history > summary').click()
    link=panel.get_by_role('link')
    link.focus()
    before=link.get_attribute('href')
    page.evaluate('window.retainedFailurePanel=document.querySelector(".wave-report-failure-pages")')
    for locale,label in [('en','Download complete JSON evidence'),('pt','Baixar evidência JSON completa')]:
        page.evaluate('(locale)=>setLanguage(locale)',locale)
        assert panel.evaluate('(node)=>node===retainedFailurePanel&&node.open')
        assert link.evaluate('(node)=>node===document.activeElement')
        assert label in link.inner_text()
        assert link.get_attribute('href')==before
        assert link.get_attribute('download')=='wave-64-failure-12.json'
        assert 'Private <literal>' in panel.locator('pre').inner_text()
        assert page.evaluate('failureReportReads')==1
    assert not errors


def test_legacy_failure_evidence_relocalizes_actual_report_without_translating_provider_data(console):
    page,_,errors,_,_=console
    page.evaluate("""async () => {
      closeModal('#wave-configurations-modal');apiReadCache.clear();window.legacyReportReads=0;
      const original=window.api;
      window.legacyReportData={wave_id:64,status:'TRANSFER_DRAINING',objects:1234,bytes:100,
        object_states:{COPY_FAILED:1234},
        tasks:[{id:407,kind:'TRANSFER',state:'FAILED',attempts:1234}],
        restore_attempts:[{id:42,submission:'AWS_ACCEPTED',status:'Complete',
          succeeded:1233,expected:1234,failed:1,completion_evidence:'COMPLETE',manifest_key:'Salvar'}],
        restore_timing:{requested_at:'2026-12-04T03:00:00Z',restore_elapsed_seconds:0},
        restore_diagnosis:{effective_accepted:1233,unexpected_failed:0,pending_evidence:1,
          action_required:true,summary:'1 object(s) reported PENDING_EVIDENCE',
          recommended_action:'Review the AWS reason below, correct the cause, then reprocess only this wave.',
          pending_availability:'AVAILABLE',can_retry_evidence:true,reasons:[
            {code:'PENDING_EVIDENCE',count:1,http_status:null,message:'No detail returned by AWS',sample_keys:['Salvar']}]},
        summary:{transfer_time_basis:'VIRTUAL_LANE',transfer_elapsed_seconds:3600,
          worker_effort_seconds:7200,transferred_files:1233,transferred_bytes:50},
        continuous_lane:{bytes_transferred:50,segments:[{worker_slot:1,
          started_at:'2026-12-04T04:00:00Z',completed_at:'2026-12-04T05:00:00Z',bytes_transferred:50}]},
        integrity:{verified:0,failed:0,pending:1234},
        object_sample:{reference:'APPLIED_REPORT_SAMPLE',order:'OBJECT_ID_ASC',total:1234,
          limit:20,offset:0,items:[]},
        transfer_failure_evidence:[{objects:1234,sample_queue_item_ids:['9007199254740993'],
          evidence:{message:'Carregando…',aws:{operation:'HeadObject',source_bucket:'Salvar',
            object_key_sha256:'abcd'.repeat(16)}}}]};
      window.api=(path,options)=>{
        if(path.split('?')[0]==='/api/waves/64/report'){
          legacyReportReads++;return Promise.resolve(legacyReportData);
        }
        return original(path,options);
      };
      await report(64);
    }""")
    evidence=page.locator('.transfer-failure-evidence')
    history=page.locator('.wave-error-history > summary')
    history.click()
    page.evaluate('window.retainedLegacyEvidence=document.querySelector(".transfer-failure-evidence")')
    page.evaluate("document.querySelector('.wave-report-operational-summary details').open=true")
    before=page.evaluate('JSON.stringify(legacyReportData)')
    for locale,count in [('en','1,234'),('pt','1.234')]:
        page.evaluate('(locale)=>setLanguage(locale)',locale)
        assert evidence.evaluate('(node)=>node===retainedLegacyEvidence')
        assert history.evaluate('(node)=>node===document.activeElement&&node.parentElement.open')
        assert evidence.locator('h3').inner_text()==page.evaluate("t('waveFailureEvidence.title')")
        assert evidence.locator('b').inner_text()==count
        assert evidence.locator('dd').all_text_contents()==['HeadObject','Salvar','abcd'*16]
        assert evidence.locator('p').nth(1).inner_text()=='Carregando…'
        attempts=page.locator('.wave-report-metadata-attempts')
        assert ('1,233/1,234 accepted' if locale=='en' else '1.233/1.234 aceitos') in attempts.inner_text()
        assert page.evaluate("t('waveReportMetadata.submission')") in attempts.inner_text()
        assert attempts.locator('code').inner_text()=='Salvar'
        assert ('attempts: 1,234' if locale=='en' else 'tentativas: 1.234') in page.locator('.wave-report-metadata-tasks').inner_text()
        timing=page.locator('.wave-report-operational-summary')
        assert timing.count()==1
        assert timing.locator('h3').inner_text()==page.evaluate("t('waveOperationalSummary.title')")
        assert timing.locator('details').evaluate('(node)=>node.open')
        assert timing.locator('tr').first.locator('td').first.inner_text()==page.evaluate('duration(3600)')
        assert timing.locator('tr').nth(2).locator('td').first.inner_text()==page.evaluate('duration(7200)')
        diagnosis=page.locator('.restore-diagnosis')
        assert 'warning' in diagnosis.get_attribute('class').split()
        assert diagnosis.locator('h3').inner_text()==page.evaluate("t('migrationWaveReport.pendingReceipt')")
        assert diagnosis.locator('tbody code').last.inner_text()=='Salvar'
        assert diagnosis.locator('button').inner_text()==page.evaluate("t('restoreDiagnosisUI.reload')")
        assert ('1,233 / 1,234' if locale=='en' else '1.233 / 1.234') in diagnosis.inner_text()
        assert page.evaluate('legacyReportReads')==1
        assert page.evaluate('JSON.stringify(legacyReportData)')==before
    help_icon=page.locator('.wave-report-operational-summary .help').nth(2)
    help_icon.focus()
    for locale in ('en','pt'):
        page.evaluate('(locale)=>setLanguage(locale)',locale)
        assert help_icon.evaluate('(node)=>node===document.activeElement')
        assert help_icon.get_attribute('data-help') in page.locator('#raijin-context-tooltip').inner_text().replace('\n',' ')
        assert page.evaluate('legacyReportReads')==1
    assert not errors


@pytest.mark.parametrize('language',['en','pt'])
def test_complete_monitor_compact_action_preserves_table_and_pagination(console,language):
    from test_restore_monitor_dismiss_layout_browser import layout
    page,_,errors,_,_=console
    page.evaluate('(language)=>setLanguage(language)',language)
    state={'eligible':False};reads=[];writes=[]
    def monitor(route):
        reads.append(route.request.url)
        route.fulfill(json={'project_id':None,'page':1,'total_pages':1,'total_items':5,
            'items':[{'wave_id':145+i,'wave_name':f'Stable wave {i}',
                'status':'COMPLETED' if i==4 else 'TRANSFER_DRAINING',
                'can_dismiss':state['eligible'] and i==4,
                'total_files':100,'total_bytes':1000000,'restored_files':100,'restored_bytes':1000000,
                'transferred_files':100 if i==4 else 50,'transferred_bytes':1000000 if i==4 else 500000}
                for i in range(5)]})
    page.route(re.compile(r'/api/restore-monitor(?:\?.*)?$'),monitor)
    page.route(re.compile(r'/api/transfer-queue(?:\?.*)?$'),lambda route:route.fulfill(
        json={'project_id':None,'waves':[],'continuous_lane':{}}))
    page.route('**/api/waves/149/restore-monitor/dismiss**',lambda route:(writes.append(route.request.method),route.fulfill(json={'dismissed':True})))
    page.evaluate("""()=>{document.querySelectorAll('.modal').forEach(node=>node.classList.add('hidden'));
      showView('queue');}""")
    page.locator('.restore-operation .queue-wave-link').filter(has_text='#149').wait_for()
    page.wait_for_function("document.querySelector('.restore-operation').getAttribute('aria-busy')==='false'")
    before=layout(page);state['eligible']=True
    page.evaluate('raijinRefreshRestoreMonitor()')
    button=page.locator('[data-restore-monitor-dismiss="149"]');button.wait_for()
    after=layout(page)
    assert len(before)==len(after)
    for original,current in zip(before,after):assert current==pytest.approx(original,abs=.1)
    assert button.bounding_box()['width']==24 and button.bounding_box()['height']==24
    assert button.inner_text()=='' and button.locator('svg').count()==1
    assert not button.get_attribute('title')
    button.focus();button.press('Enter')
    page.locator('#confirm-modal').wait_for(state='visible')
    assert page.locator('#confirm-modal-message').inner_text()==page.evaluate("t('restoreMonitor.confirm',{id:149})")
    page.evaluate('finishConfirmation(false)')
    assert not writes and not errors


def test_wave_overview_sorts_all_pages_and_keeps_last_good_list(console):
    p,_,errors,_,_=console
    p.set_default_timeout(7000)
    reads=[]
    waves=[dict(wave_id=i,wave_name=f'Batch <{i}>',project_name=f'Project {7-i}',
                express_p0=i==6,
                status='RESTORING' if i<6 else 'TRANSFER_DRAINING',total_bytes=i*1024,total_files=7-i,
                tier_totals={'GLACIER':dict(objects=6-i,bytes=1024*(i-1)), 'STANDARD':dict(objects=1,bytes=1024)},
                expiry_clock=dict(has_restore=i>1,expires_at=f'2026-12-0{7-i}T00:00:00Z'))
           for i in range(1,7)]
    def monitor(route):
        url=route.request.url
        number=2 if 'page=2' in url else 1
        items=waves[(number-1)*5:number*5]
        if 'overview=true' in url:
            reads.append(number)
            assert 'project_id=' not in url
            if len(reads)==4:
                items=waves[:1]
        route.fulfill(json=dict(project_id=None,page=number,page_size=5,total_pages=2,total_items=6,items=items))
    p.route(re.compile(r'/api/restore-monitor(?:\?.*)?$'),monitor)
    p.evaluate("""()=>{
      document.querySelectorAll('.modal').forEach(node=>node.classList.add('hidden'));
      const original=window.api;
      window.api=(path,options)=>path==='/api/transfer-queue'?new Promise(()=>{}):original(path,options);
      showView('queue');
    }""")
    trigger=p.locator('#monitor-overview-open')
    trigger.click()
    modal=p.locator('#monitor-overview')
    first=modal.locator('tbody tr').first
    first.wait_for()
    assert '#6 Batch <6>' in first.inner_text() and 'GLACIER' in first.inner_text()
    assert first.locator('.p0-crown').count() == 1
    assert 'Tamanho por tier' in modal.inner_text()
    icon=modal.locator('h2 .help')
    popup=p.locator('#raijin-context-tooltip')
    icon.focus()
    assert 'pausadas manualmente' in popup.inner_text()
    assert 'prontos para retomada' in popup.inner_text()
    p.evaluate("setLanguage('en')")
    assert 'Size by tier' in modal.inner_text()
    # This fixture does not provide platform health. Dismiss its unrelated
    # alert just as an operator would before interacting with the toolbar.
    p.evaluate("dismissTopAlert('platform-unavailable')")
    modal.get_by_label('P0 only').check()
    assert modal.locator('tbody tr').count() == 1
    assert '#6 Batch' in first.inner_text()
    modal.get_by_label('P0 only').uncheck()
    icon.hover()
    assert 'manually paused' in popup.inner_text()
    assert 'already copying' in popup.inner_text()
    assert icon.get_attribute('aria-label') == icon.get_attribute('data-popup-text')
    assert not icon.get_attribute('title')
    headers=modal.locator('th')
    for index,identity in enumerate([6,1,6,1,6,1]):
        header=headers.nth(index)
        for order,expected in [('ascending',identity),('descending',7-identity if index!=2 else 2)]:
            header.locator('button').click()
            assert header.get_attribute('aria-sort')==order
            assert f'#{expected} Batch' in first.inner_text()
    assert reads==[1,2]
    # The fixture's unrelated bucket discovery notification overlays the toolbar.
    p.locator('#notification-stack').evaluate("node => node.replaceChildren()")
    modal.locator('[data-refresh]').click()
    modal.get_by_text('Refresh failed.',exact=False).wait_for()
    assert '#6 Batch' in first.inner_text()
    p.evaluate("setLanguage('pt')")
    assert 'Falha na atualização' in modal.inner_text()
    modal.locator('[data-close]').click()
    assert not modal.is_visible()
    assert not errors


@pytest.mark.parametrize('failed',[False,True],ids=['pending','failed'])
def test_first_queue_monitor_is_independent_of_pending_lane(console,failed):
    p,_requests,errors,_old,_controls=console
    monitor_reads=[]
    def monitor(route):
        monitor_reads.append(route.request.url)
        route.fulfill(json=dict(project_id=None,page=1,total_pages=1,total_items=1,items=[
            dict(wave_id=118,status='TRANSFER_DRAINING',wave_name='restored wave',
                 total_files=10,restored_files=10,transferred_files=4)]))
    p.route(re.compile(r'/api/restore-monitor(?:\?.*)?$'),monitor)
    p.evaluate("""()=>{
      document.querySelectorAll('.modal').forEach(node=>node.classList.add('hidden'));
      const original=window.api;
      window.api=(path,options)=>path==='/api/transfer-queue'
        ?new Promise((resolve,reject)=>{window.resolveLane=resolve;window.rejectLane=reject}):original(path,options);
      showView('queue');
    }""")
    p.wait_for_function('Boolean(window.resolveLane)')
    p.wait_for_function("document.querySelector('#transfer-queue .restore-operation')?.textContent.includes('#118')")
    assert not p.locator('.lane-operation .metric,.queue-lane-details').count()
    assert not p.locator('#global-transfer-drain-button').is_visible()
    assert p.locator('.lane-operation [role=status]').count()==1
    if failed:
        p.evaluate("rejectLane(Object.assign(Error('lane unavailable'),{status:500}))")
        p.wait_for_function("document.querySelector('.lane-operation [role=status]')?.textContent.includes('indisponíveis')")
        assert '#118' in p.locator('#transfer-queue .restore-operation').inner_text()
        assert not p.locator('#global-transfer-drain-button').is_visible()
        assert not errors
        return
    p.evaluate("resolveLane({project_id:null,waves:[],continuous_lane:{available_items:9}})")
    p.wait_for_function("Boolean(document.querySelector('.queue-lane-details'))")
    assert '#118' in p.locator('#transfer-queue .restore-operation').inner_text()
    assert len(monitor_reads)==1 and 'project_id=' not in monitor_reads[0]
    assert not errors


@pytest.mark.parametrize('recovery',['stream-ready','visible-again','lane-pending'])
def test_complete_queue_recovers_monitor_after_stream_ready_without_lane_change(console,recovery):
    p,requests,errors,_old,_controls=console
    counts={'transferred':1}
    monitor_reads=[]
    def monitor(route):
        monitor_reads.append(route.request.url)
        route.fulfill(json=dict(project_id=None,page=1,total_pages=1,total_items=1,items=[
            dict(wave_id=118,status='TRANSFER_DRAINING',wave_name='restored wave',
                 total_files=10,restored_files=10,transferred_files=counts['transferred'])
        ]))
    p.route(re.compile(r'/api/restore-monitor(?:\?.*)?$'),monitor)
    p.route(re.compile(r'/api/transfer-queue(?:\?.*)?$'),
            lambda route:route.fulfill(json=dict(project_id=None,waves=[],continuous_lane={})))
    p.evaluate("""()=>{document.querySelectorAll('.modal').forEach(node=>node.classList.add('hidden'));
      showView('queue');}""")
    p.wait_for_function("document.querySelector('#transfer-queue .restore-operation')?.textContent.includes('#118')")
    initial=len(monitor_reads)
    counts['transferred']=4
    if recovery=='lane-pending':
        p.evaluate("""()=>{
          const original=window.api;
          window.api=(path,options)=>path==='/api/transfer-queue'
            ?new Promise(()=>{window.testLanePending=true}):original(path,options);
        }""")
    if recovery!='visible-again':
        p.evaluate("""()=>{
          const stream=testStreams.find(stream=>stream.url==='/api/stream/operations'&&!stream.closed);
          if(!stream)throw new Error('Production operation stream was not opened');
          stream.onerror();
          stream.dispatchEvent(new Event('ready'));
        }""")
    else:
        p.evaluate("""()=>{
          window.testHidden=true;
          Object.defineProperty(document,'hidden',{configurable:true,get:()=>testHidden});
          document.dispatchEvent(new Event('visibilitychange'));
          for(let i=0;i<20;i++)window.raijinRefreshRestoreMonitor({publication:true});
        }""")
        p.wait_for_timeout(350)
        assert len(monitor_reads)==initial
        assert p.evaluate("testStreams.filter(s=>s.url==='/api/stream/operations').every(s=>s.closed)")
        p.evaluate("""()=>{
          testHidden=false;document.dispatchEvent(new Event('visibilitychange'));
          testStreams.find(s=>s.url==='/api/stream/operations'&&!s.closed).dispatchEvent(new Event('ready'));
        }""")
    if recovery=='lane-pending':
        p.wait_for_function('window.testLanePending')
    p.wait_for_function("document.querySelector('#transfer-queue .queue-file-delta')?.textContent==='+3'")
    assert len(monitor_reads)>initial
    assert len(monitor_reads)<=initial+2
    assert all('project_id=' not in url for url in monitor_reads)
    assert not errors


def upload(p, missing=False):
    content='\n'.join(f's3://test-source/next-{i:04d}' for i in range(1288))
    if missing:content+='\ns3://test-source/not-discovered'
    p.locator('#dynamic-wave-size').fill('5')
    p.locator('#dynamic-restore-days').fill('3')
    with p.expect_file_chooser() as chooser:
        p.get_by_role('button',name='Importar arquivo de objetos').click()
    chooser.value.set_files(dict(name='next.txt',mimeType='text/plain',buffer=content.encode()))
    p.wait_for_function("document.querySelector('#import-pipeline-wave-preview').textContent.includes('1.288')")


def refresh(p):
    p.evaluate('''async()=>{apiReadCache.clear();await loadSummary();await loadSources();}''')


@pytest.mark.parametrize('console',['ADMIN'],indirect=True)
def test_complete_backup_modal_loads_real_endpoints_after_wait(console):
    p,_requests,errors,_old,_controls=console
    with m.SessionLocal.begin() as session:
        session.add(m.OciBucketCache(id=77,bucket_ocid='ocid1.bucket.oc1.vcp.test',name='backup-test',lifecycle_state='active'))
    client=client_for('ADMIN');attempts=[]
    def backup(route):
        url=urlsplit(route.request.url);attempts.append((url.path,url.query))
        if url.path.endswith('/configuration') and sum(path.endswith('/configuration') for path,_ in attempts)==1:
            return route.fulfill(status=202,json={'raijin_async_read':{'state':'WAITING','retry_after_seconds':5}},
                headers={'X-Raijin-Async-State':'WAITING','Cache-Control':'no-store'})
        response=client.get(url.path+('?' + url.query if url.query else ''))
        return route.fulfill(status=response.status_code,body=response.content,content_type=response.headers.get('content-type','application/json'))
    p.route(re.compile(r'/api/admin/postgres-backup/(?:configuration|buckets)(?:\?.*)?$'),backup)
    try:
        p.evaluate('''()=>{window.backupRetryTimers=new Map();let next=800000;const realSet=window.setTimeout,realClear=window.clearTimeout;
          Math.random=()=>0;window.setTimeout=(fn,ms,...args)=>ms===5000&&!new Error().stack.includes('button-tooltips.js')?(backupRetryTimers.set(++next,fn),next):realSet(fn,ms,...args);
          window.clearTimeout=id=>backupRetryTimers.delete(id)||realClear(id);
          [...document.querySelectorAll('#settings-menu-options button')].find(button=>button.textContent.includes('Backup')).click()}''')
        p.wait_for_function('backupRetryTimers.size===1')
        assert p.locator('#postgres-backup-modal').is_visible()
        assert p.locator('#postgres-backup-modal [name=bucket]').is_disabled()
        p.evaluate('''()=>{const [id,fn]=[...backupRetryTimers.entries()][0];backupRetryTimers.delete(id);fn()}''')
        p.wait_for_function("!document.querySelector('#postgres-backup-modal [name=bucket]').disabled")
        assert p.locator('#postgres-backup-modal [name=bucket] option[value=backup-test]').count()==1
        assert p.locator('#postgres-backup-modal [data-form] button[type=submit]').is_disabled()
        assert all('managed_read=true' in query for _,query in attempts)
        assert not errors
    finally:client.close()


@pytest.mark.parametrize('console',['ADMIN'],indirect=True)
@pytest.mark.parametrize('busy',[False,True],ids=['http-503','server-wait'])
def test_complete_console_settings_catalog_recovers_after_transient_error(console,busy):
    p,_requests,errors,_old,_controls=console
    attempts=[]
    def oci(route):
        attempts.append(route.request.url)
        if len(attempts)==1:
            if busy:return route.fulfill(status=202,json={'raijin_async_read':{'state':'WAITING','retry_after_seconds':5}},
                headers={'X-Raijin-Async-State':'WAITING','Cache-Control':'no-store'})
            return route.fulfill(status=503,json={'detail':'temporariamente indisponível'})
        return route.fulfill(json={'buckets':[{'name':'backup-recovered'}],'refreshed_at':'2026-12-15T12:00:00Z'})
    p.route(re.compile(r'/api/oci/buckets(?:\?.*)?$'),oci)
    p.evaluate('''()=>{
      apiReadCache.clear();window.catalogRetryTimers=new Map();let next=800000;
      // Retry uses an absolute deadline. Let one millisecond elapse between
      // computing it and arming the timer, independent of host load.
      const now=Date.now();let tick=0;Date.now=()=>now+tick++;
      const realSet=window.setTimeout,realClear=window.clearTimeout;Math.random=()=>0;
      window.setTimeout=(fn,ms,...args)=>[4999,5000].includes(ms)&&!new Error().stack.includes('button-tooltips.js')
        ?(catalogRetryTimers.set(++next,{fn,ms}),next):realSet(fn,ms,...args);
      window.clearTimeout=id=>catalogRetryTimers.delete(id)||realClear(id);
      openSettingsSection('settings-oci');
    }''')
    if not busy:
        p.wait_for_function("document.querySelector('#oci-bucket-cache-status').textContent.includes('indisponível')")
    assert p.locator('#settings-topic-modal').is_visible()
    p.wait_for_function('catalogRetryTimers.size===1')
    assert p.evaluate('[...catalogRetryTimers.values()][0].ms')==(5000 if busy else 4999)
    p.evaluate('''()=>{const [id,{fn}]=[...catalogRetryTimers.entries()][0];catalogRetryTimers.delete(id);fn()}''')
    p.wait_for_function("[...document.querySelectorAll('#oci-bucket-options option')].some(option=>option.value==='backup-recovered')")
    assert len(attempts)==2
    assert not errors


@pytest.mark.parametrize('console',['ADMIN'],indirect=True)
def test_bundle_precheck_closes_without_starting_or_repeating_collection(console):
    p,_,errors,_,_=console
    p.evaluate("""()=>{
      const real=window.api;window.bundleCalls=[];
      window.api=(path,opts={})=>{
        // The passive PAR indicator is independent of the cancellable click precheck.
        if(path==='/api/admin/diagnostic-bundle'&&!opts.signal&&!opts.method)
          return Promise.resolve({configured:true});
        if(path==='/api/admin/diagnostic-bundle'||path.startsWith('/api/admin/application-logs')&&opts.method)
          return new Promise(resolve=>bundleCalls.push({path,opts,resolve}));
        if(path.startsWith('/api/admin/application-logs'))return Promise.resolve({pending:false});
        return real(path,opts);
      };
      window.startBundle=()=>{
        openSettingsSection('console-application-logs-section');
        const button=document.querySelector('#console-diagnostic-bundle');
        button.click();button.click();
      };
      startBundle();
    }""")
    p.wait_for_function('bundleCalls.length>0')
    assert p.evaluate('bundleCalls.length') == 1
    p.evaluate("closeSettingsTopicModal()")
    assert p.evaluate('bundleCalls[0].opts.signal.aborted')
    p.evaluate("bundleCalls[0].resolve({configured:true});startBundle()")
    p.wait_for_function('bundleCalls.length>=2')
    assert p.evaluate('bundleCalls[1].path') == '/api/admin/diagnostic-bundle'
    p.evaluate("bundleCalls[1].resolve({configured:true})")
    p.wait_for_function('bundleCalls.length>=3')
    p.evaluate("closeSettingsTopicModal();startBundle()")
    assert p.evaluate("bundleCalls.map(call=>call.opts.method||'GET')") == ['GET','GET','POST']
    assert p.evaluate('bundleCalls[2].path') == '/api/admin/application-logs'
    assert not errors


@pytest.mark.parametrize('console',['ADMIN'],indirect=True)
def test_iam_probe_has_one_owner_and_keeps_last_result_on_failure(console):
    p,_,errors,_,_=console
    p.evaluate("""()=>{
      openSettingsSection('settings-oci');
      const real=window.api;window.probes=[];
      window.api=(path,opts)=>path==='/api/oci/iam-preflight/validate'
        ? new Promise((resolve,reject)=>probes.push({opts,resolve,reject})) : real(path,opts);
      runOciIamPreflight();runOciIamPreflight();
    }""")
    p.wait_for_function('probes.length>0')
    assert p.evaluate('probes.length') == 1
    p.evaluate("closeSettingsTopicModal()")
    assert p.evaluate('probes[0].opts.signal.aborted')
    p.evaluate("openSettingsSection('settings-oci');void runOciIamPreflight()")
    p.wait_for_function('probes.length===2')
    p.evaluate("probes[1].resolve({ready:true,checks:[{name:'OCI destination bucket Salvar',detail:'Read authorized.'}],note:'current-check'})")
    p.wait_for_function("document.querySelector('#oci-iam-preflight').textContent.includes('current-check')")
    p.evaluate("probes[0].resolve({ready:false,note:'obsolete'});void runOciIamPreflight()")
    p.wait_for_function('probes.length===3')
    p.evaluate("probes[2].reject(Error('Offline'))")
    p.wait_for_function("document.querySelector('#oci-iam-status')?.textContent.includes('indisponível')")
    assert 'current-check' in p.locator('#oci-iam-preflight').inner_text()
    assert 'obsolete' not in p.locator('#oci-iam-preflight').inner_text()
    assert 'Última resposta recebida' in p.locator('#oci-iam-preflight').inner_text()
    assert 'Leitura autorizada.' in p.locator('#oci-iam-preflight').inner_text()
    p.evaluate("setLanguage('en')")
    assert 'Last response received at' in p.locator('#oci-iam-preflight').inner_text()
    assert 'OCI destination bucket Salvar' in p.locator('#oci-iam-preflight').inner_text()
    assert 'Read authorized.' in p.locator('#oci-iam-preflight').inner_text()
    assert 'Historical result only' in p.locator('#oci-iam-preflight').inner_text()
    assert p.evaluate('probes.length') == 3
    p.evaluate("setLanguage('pt')")
    p.evaluate("void runOciIamPreflight()")
    p.wait_for_function('probes.length===4')
    p.evaluate("probes[3].reject(Object.assign(Error('Denied'),{status:403}))")
    p.wait_for_function("document.querySelector('#oci-iam-preflight').childElementCount===0")
    p.evaluate("setLanguage('en')")
    assert p.locator('#oci-iam-preflight').inner_text() == ''
    assert not errors


@pytest.mark.parametrize('console',['ADMIN'],indirect=True)
def test_complete_console_aws_settings_recovers_after_transient_error(console):
    p,_requests,errors,_old,_controls=console
    attempts=[]
    def aws(route):
        attempts.append(route.request.url)
        if len(attempts)==1:return route.fulfill(status=503,json={'detail':'temporariamente indisponível'})
        return route.fulfill(json=[{'id':88,'label':'AWS recuperada','aws_account_id':'123456789012',
            'regions':[],'sources':0}])
    p.route(re.compile(r'/api/aws-connections(?:\?.*)?$'),aws)
    p.evaluate('''()=>{
      apiReadCache.clear();window.catalogRetryTimers=new Map();let next=800000;
      const realSet=window.setTimeout,realClear=window.clearTimeout;Math.random=()=>0;
      window.setTimeout=(fn,ms,...args)=>[4999,5000].includes(ms)&&!new Error().stack.includes('button-tooltips.js')?(catalogRetryTimers.set(++next,fn),next):realSet(fn,ms,...args);
      window.clearTimeout=id=>catalogRetryTimers.delete(id)||realClear(id);
      openSettingsSection('settings-aws');
    }''')
    p.wait_for_function('catalogRetryTimers.size===1')
    assert p.locator('#settings-topic-modal').is_visible()
    p.evaluate('''()=>{const [id,fn]=[...catalogRetryTimers.entries()][0];catalogRetryTimers.delete(id);fn()}''')
    p.wait_for_function("document.querySelector('#aws-connections').textContent.includes('AWS recuperada')")
    assert len(attempts)==2
    assert not errors


@pytest.mark.parametrize('console',['ADMIN'],indirect=True)
def test_complete_console_regional_profile_opens_before_slow_reads(console):
    p,_requests,errors,_old,_controls=console
    with m.SessionLocal() as session:
        connection_id=session.get(m.Source,34).aws_connection_id
    held={'roles':[],'regions':[]}
    p.route(re.compile(r'/api/aws-connections/\d+/roles(?:\?.*)?$'),lambda route:held['roles'].append(route))
    p.route(re.compile(r'/api/aws-connections/\d+/regions(?:\?.*)?$'),lambda route:held['regions'].append(route))
    p.evaluate('''id=>{awsConnections=[{id,label:'Conta de teste'}];apiReadCache.clear();void openAwsConnectionProfiles(id)}''',connection_id)
    assert p.locator('#aws-connection-profile-modal').is_visible()
    assert 'Carregando roles' in p.locator('#aws-connection-roles-form').inner_text()
    assert p.locator('#aws-connection-profile-modal button[form="aws-connection-roles-form"]').first.is_disabled()
    p.wait_for_function("document.querySelector('#aws-connection-regions').textContent.includes('Carregando')")
    p.wait_for_timeout(100)
    assert len(held['roles'])==1 and len(held['regions'])==1
    held['regions'][0].fulfill(json=[{'id':7,'aws_region':'sa-east-1','control_bucket':'control','active':True}])
    p.wait_for_function("document.querySelector('#aws-connection-regions').textContent.includes('sa-east-1')")
    assert 'Carregando roles' in p.locator('#aws-connection-roles-form').inner_text()
    held['roles'][0].fulfill(json={'migration_role_arn':'role','batch_operations_role_arn':'batch'})
    p.wait_for_function("document.querySelector('#aws-role-migration')?.value==='role'")
    assert not errors


@pytest.mark.parametrize('console',['ADMIN'],indirect=True)
@pytest.mark.parametrize('busy',[False,True],ids=['http-503','server-wait'])
def test_complete_source_editor_retries_only_the_failed_catalog(console,busy):
    p,_requests,errors,_old,_controls=console
    with m.SessionLocal() as session:
        connection_id=session.get(m.Source,34).aws_connection_id
    attempts={'oci':0,'aws':0}
    def oci(route):
        attempts['oci']+=1
        if attempts['oci']==1:
            if busy:return route.fulfill(status=202,json={'raijin_async_read':{'state':'WAITING','retry_after_seconds':5}},
                headers={'X-Raijin-Async-State':'WAITING','Cache-Control':'no-store'})
            return route.fulfill(status=503,json={'detail':'temporariamente indisponível'})
        return route.fulfill(json={'buckets':[]})
    def aws(route):
        attempts['aws']+=1
        return route.fulfill(json=[{'id':connection_id,'label':'test-connection','aws_account_id':'123456789012',
            'secret_ocid':'test-secret','regions':[{'active':True,'aws_region':'us-east-1','control_bucket':'test-control'}],
            'sources':1,'archived_at':None}])
    p.route(re.compile(r'/api/oci/buckets(?:\?.*)?$'),oci);p.route(re.compile(r'/api/aws-connections(?:\?.*)?$'),aws)
    p.evaluate('''()=>{apiReadCache.clear();window.catalogRetryTimers=new Map();let next=800000;
      const realSet=window.setTimeout,realClear=window.clearTimeout;Math.random=()=>0;
      window.setTimeout=(fn,ms,...args)=>ms===5000?(catalogRetryTimers.set(++next,fn),next):realSet(fn,ms,...args);
      window.clearTimeout=id=>catalogRetryTimers.delete(id)||realClear(id);void startEditSource()}''')
    p.wait_for_function('catalogRetryTimers.size===1')
    assert p.locator('#source-modal').is_visible()
    assert p.locator('#source-submit').is_disabled()
    p.evaluate('''()=>{const [id,fn]=[...catalogRetryTimers.entries()][0];catalogRetryTimers.delete(id);fn()}''')
    p.wait_for_function("document.querySelector('#source-project-context').textContent.includes('Projeto:')")
    assert attempts=={'oci':2,'aws':1}
    assert p.locator('#aws-connection').input_value()==str(connection_id)
    assert not errors


@pytest.mark.parametrize('console',['ADMIN'],indirect=True)
def test_complete_page_source_editor_opens_while_catalogues_are_pending(console):
    p,_requests,errors,_old,_controls=console
    with m.SessionLocal() as session:
        connection_id=session.get(m.Source,34).aws_connection_id
    held={'aws':[],'oci':[]}
    p.route(re.compile(r'/api/aws-connections(?:\?.*)?$'),lambda route:held['aws'].append(route))
    p.route(re.compile(r'/api/oci/buckets(?:\?.*)?$'),lambda route:held['oci'].append(route))
    p.evaluate('''() => {apiReadCache.clear();void startEditSource()}''')
    p.wait_for_function("!document.querySelector('#source-modal').classList.contains('hidden')")
    assert p.locator('#source-submit').is_disabled()
    assert p.locator('#name').is_disabled()
    assert p.locator('#name').input_value()=='test-source'
    assert p.locator('#bucket').input_value()=='test-source'
    assert 'Carregando configurações' in p.locator('#source-project-context').inner_text(), (len(held['aws']),len(held['oci']),errors)
    assert len(held['aws'])==1 and len(held['oci'])==1
    held['oci'][0].fulfill(json={'buckets':[]})
    assert p.locator('#source-submit').is_disabled()  # AWS is still pending.
    held['aws'][0].fulfill(json=[{'id':connection_id,'label':'test-connection','aws_account_id':'123456789012',
        'secret_ocid':'test-secret','regions':[{'active':True,'aws_region':'us-east-1','control_bucket':'test-control'}],
        'sources':1,'archived_at':None}])
    p.wait_for_function("document.querySelector('#name').value==='test-source'")
    assert p.locator('#aws-connection').input_value()==str(connection_id)
    assert not errors


def test_operator_source_editor_preserves_connection_without_admin_reads(console):
    p,requests,errors,_old,_controls=console
    with m.SessionLocal() as session:
        connection_id=session.get(m.Source,34).aws_connection_id
    before=len(requests)
    p.evaluate('void startEditSource()')
    p.wait_for_function("document.querySelector('#name').value==='test-source'")
    assert p.locator('#aws-connection').input_value()==str(connection_id)
    assert p.locator('#aws-connection').is_disabled()
    assert not [item for item in requests[before:] if item['path'] in ('/api/aws-connections','/api/oci/buckets')]
    assert not errors


def test_source_editor_moves_region_actions_to_header_without_unlocking_route(console):
    p,_requests,errors,_old,_controls=console
    p.evaluate('''()=>{const s=sources.find(item=>String(item.id)===String(selectedSource));
      s.aws_bucket_region=null;s.aws_region_alignment={status:'BUCKET_REGION_UNKNOWN',ready:false};
      void startEditSource();}''')
    p.wait_for_selector('#source-region-header-revalidate')
    assert p.locator('#source-modal .modal-header #source-submit').count()==1
    assert p.locator('#source-submit').get_attribute('form')=='source-form'
    assert p.locator('#source-modal .modal-header #source-region-header-revalidate').count()==1
    assert p.locator('.aws-region-field .source-region-label-led[data-state="error"]').count()==1
    assert 'Desconhecida' in p.locator('#source-region-info').inner_text()
    assert p.locator('#region').get_attribute('type')=='hidden'
    revalidate=p.locator('#source-region-header-revalidate').bounding_box()
    save=p.locator('#source-submit').bounding_box()
    close=p.locator('#source-modal .modal-close').bounding_box()
    assert revalidate['x']<save['x']<close['x']
    assert abs(revalidate['y']-save['y'])<2 and abs(save['y']-close['y'])<2
    assert not errors


@pytest.mark.parametrize('console',['ADMIN'],indirect=True)
def test_complete_page_new_source_opens_and_cancels_on_project_change(console):
    p,_requests,errors,_old,_controls=console
    with m.SessionLocal() as session:
        connection_id=session.get(m.Source,34).aws_connection_id
    p.wait_for_function("document.querySelector('#migration-project-select option[value=\"2\"]')")
    p.evaluate("document.querySelector('#migration-project-select').value='2'")
    held={'aws':[],'oci':[]}
    p.route(re.compile(r'/api/aws-connections(?:\?.*)?$'),lambda route:held['aws'].append(route))
    p.route(re.compile(r'/api/oci/buckets(?:\?.*)?$'),lambda route:held['oci'].append(route))
    p.evaluate('void openNewSourceModal()')
    p.wait_for_function("!document.querySelector('#source-modal').classList.contains('hidden')")
    assert p.locator('#source-submit').is_disabled() and p.locator('#name').is_disabled()
    assert 'carregando configurações' in p.locator('#source-project-context').inner_text()
    assert len(held['aws'])==1 and len(held['oci'])==1
    held['oci'][0].fulfill(json={'buckets':[]})
    held['aws'][0].fulfill(json=[{'id':connection_id,'label':'test-connection','aws_account_id':'123456789012',
        'secret_ocid':'test-secret','regions':[{'active':True,'aws_region':'us-east-1','control_bucket':'test-control'}],
        'sources':1,'archived_at':None}])
    p.wait_for_function("!document.querySelector('#source-submit').disabled")
    p.evaluate("void openNewSourceModal();document.dispatchEvent(new CustomEvent('raijin:project-changed',{detail:{projectId:'3'}}))")
    assert 'hidden' in p.locator('#source-modal').get_attribute('class')
    assert not errors


def test_complete_page_keeps_previous_project_totals_after_partial_read(console):
    p, _requests, errors, _old, controls = console
    controls['project_summary'] = dict(id=2,name='Test project',status='READY',source_count=1,
        inventory=dict(objects=42,bytes=1024,transferred_objects=20,transferred_bytes=512),
        waves=dict(total=4),completion=dict(sources=[]),cost=dict(one_time=None),
        read_model=dict(computed_at='2024-06-01T12:00:00Z'))
    p.evaluate('''() => {const select=document.querySelector('#migration-project-select');
      select.value='2';select.dispatchEvent(new Event('change',{bubbles:true}))}''')
    p.wait_for_function("document.querySelector('#migration-project-summary')?.textContent.includes('42')")
    controls['project_summary'] = dict(id=2,name='Test project',status='UNKNOWN',source_count=1,
        inventory=dict(objects=None,bytes=None,transferred_objects=None,transferred_bytes=None),
        waves=dict(total=None),completion=dict(sources=[]),cost=dict(one_time=None))
    p.evaluate('''async () => {apiReadCache.clear();await window.raijinRefreshProjectSummary()}''')
    summary=p.locator('#migration-project-summary')
    assert 'valores anteriores foram preservados' in summary.inner_text(), summary.inner_html()
    assert summary.locator('.metric').nth(3).locator('b').first.inner_text()=='42'
    assert summary.locator('.metric').nth(4).locator('b').first.inner_text()=='20'
    assert p.locator('#migration-project-archive').is_disabled()
    controls['project_summary']['inventory']['objects']=100
    controls['project_summary']['inventory']['bytes']=2048
    controls['project_summary']['read_model']=dict(computed_at='2025-06-01T12:00:00Z')
    p.evaluate('''async () => {apiReadCache.clear();await window.raijinRefreshProjectSummary()}''')
    assert summary.locator('.metric').nth(4).locator('.migration-project-delivery-percent').all_inner_texts()==['—','—']
    assert not errors


def test_complete_page_project_summary_retries_to_real_endpoint(console):
    p, _requests, errors, _old, controls = console
    p.wait_for_function("document.querySelector('#migration-project-select option[value=\"2\"]')")
    p.evaluate('''()=>{const select=document.querySelector('#migration-project-select');
      select.value='2';select.dispatchEvent(new Event('change',{bubbles:true}))}''')
    p.wait_for_function("String(window.raijinSelectedProjectId)==='2'")
    p.wait_for_function("document.querySelector('#migration-project-summary .migration-project-summary')")
    p.evaluate('''async()=>{apiReadCache.clear();await window.raijinRefreshProjectSummary();window.projectStatuses=[];
      const original=window.fetch;window.fetch=async(...args)=>{const response=await original(...args);
        if(String(args[0]).includes('/api/migration-projects/2/summary'))projectStatuses.push(response.status);return response}}''')
    before=p.locator('#migration-project-summary').inner_text()
    controls['project_summary_failures']=1
    p.evaluate('''async()=>{apiReadCache.clear();await window.raijinRefreshProjectSummary().catch(()=>{})}''')
    assert p.locator('#migration-project-summary').inner_text()==before
    p.wait_for_function('projectStatuses.length>=2',timeout=12000)
    assert p.evaluate('projectStatuses')==[503,200]
    assert not errors


def test_source_inventory_language_switch_retains_metric_and_snapshot(console):
    p, requests, errors, _old, controls = console
    p.evaluate("closeModal('#wave-configurations-modal')")
    controls['source_summary']=dict(source_id=34,objects=1234,bytes=1024,object_states={},
        discovery=dict(status='DISCOVERED',mode='REMOTE_LIST',pages_completed=1234,
                       inventory_health=dict(state='OLD',age_seconds=32*86400,old_after_days=30,
                                             last_completed_at='2026-11-01T16:00:00Z')),
        storage_class_sizes=[dict(storage_class='STANDARD',objects=1234,bytes=1024)])
    p.evaluate("""async()=>{
        Object.assign(sources.find(s=>s.id==34),{aws_bucket_region:'sa-east-1',
            pipeline_scheduled_restores:true,pipeline_restore_days:3});
        apiReadCache.clear();await loadSummary();
    }""")
    tags=p.locator('#source-context-tags')
    warning=tags.locator('.inventory-health-tag')
    region=tags.locator('.bucket-region-tag')
    metric=p.locator('#source-summary select')
    metric.select_option('objects')
    metric.focus()
    start=len(requests)
    for lang,old,method,label,count,hint in [
            ('en','Old inventory · 32d','Remote API','Files','1,234','Last completed discovery:'),
            ('pt','Inventário antigo · 32d','API remota','Arquivos','1.234','Último discovery completo:')]:
        p.evaluate('lang=>setLanguage(lang)',lang)
        assert warning.inner_text()==old
        assert warning.get_attribute('data-popup-text').startswith(hint)
        assert warning.get_attribute('tabindex')=='0'
        assert method in tags.locator('.source-tag-discovery').text_content()
        assert region.text_content()=='Bucket: sa-east-1'
        assert 'HeadBucket' in region.get_attribute('data-popup-text')
        assert metric.input_value()=='objects' and metric.evaluate('el=>el===document.activeElement')
        assert metric.locator('option:checked').inner_text()==label
        assert p.locator('.source-tier-distribution li').inner_text()==count
        assert p.locator('.source-object-total').inner_text()==count
        assert count in p.locator('.source-inventory-status').inner_text()
    assert not [r for r in requests[start:] if r['path']=='/api/sources/34/summary']
    assert not errors


def test_complete_page_preserves_partial_source_totals_per_context(console):
    p, _requests, errors, _old, controls = console
    controls['source_summary'] = dict(source_id=34,objects=42,bytes=1024,object_states={},
        discovery=dict(status='DISCOVERED'),pipeline=dict(status='NOT_STARTED'),
        read_model=dict(computed_at='2024-06-01T12:00:00Z'))
    p.evaluate('''async () => {apiReadCache.clear();await loadSummary()}''')
    details=p.locator('#source-summary .source-summary-inventory-details')
    assert 'Objetos: 42' in details.inner_text()
    controls['source_summary']['objects']=None
    controls['source_summary']['bytes']=2048
    p.evaluate('''async () => {apiReadCache.clear();await loadSummary()}''')
    assert 'Objetos: 42' in details.inner_text()
    assert '2 KB' in details.inner_text()
    assert details.locator('.source-inventory-stale').is_visible()
    assert '2024' in details.locator('.source-inventory-stale').inner_text()
    assert p.evaluate("retainSourceInventoryValues({objects:null,bytes:null},'other','2').objects") is None
    controls['source_summary']['objects']=0
    controls['source_summary']['bytes']=None
    p.evaluate('''async () => {sourceSummaryCache=null;apiReadCache.clear();await loadSummary()}''')
    assert 'Objetos: 0' in details.inner_text()
    assert 'Tamanho: —' in details.inner_text()
    assert details.locator('.source-inventory-stale').count()==0
    assert not errors


def test_complete_page_summary_presentation_reuses_read_after_cache_expiry(console):
    p,requests,errors,_old,controls=console
    p.evaluate("closeModal('#wave-configurations-modal')")
    controls['source_summary']=dict(source_id=34,objects=42,bytes=1024,object_states={},
        discovery=dict(status='DISCOVERED',changes={'MODIFIED':1}),pipeline=dict(status='NOT_STARTED'),
        storage_class_sizes=[dict(storage_class='DEEP_ARCHIVE',objects=42,bytes=1024)])
    p.evaluate('''()=>{apiReadCache.clear();const original=apiReadCache.set.bind(apiReadCache);
      apiReadCache.set=(key,value)=>{if(String(key).includes('/api/sources/34/summary'))value.expiresAt=0;return original(key,value)}}''')
    start=len(requests)
    p.evaluate('''async()=>{await loadSummary()}''')
    reads=[r for r in requests[start:] if r['method']=='GET' and r['path']=='/api/sources/34/summary']
    assert len(reads)==1
    assert 'Objetos: 42' in p.locator('#source-summary').inner_text()
    icon=p.locator('#source-summary .s3-tier-icon')
    assert icon.get_attribute('aria-label')=='S3 DEEP_ARCHIVE'
    host=p.locator('#source-summary .source-tier-distribution')
    assert host.locator('li').inner_text()=='100%'
    assert host.locator('.s3-tier-slice').get_attribute('fill')==icon.get_attribute('stroke')
    assert 'todos os prefixos do bucket' in p.locator('.source-summary-scope').inner_text()
    icon.hover(timeout=5000)
    popup=p.locator('.raijin-tooltip:visible').filter(has_text='S3 DEEP_ARCHIVE')
    assert popup.inner_text(timeout=3000)=='S3 DEEP_ARCHIVE'
    p.mouse.move(0,0)
    popup.wait_for(state='hidden',timeout=3000)
    icon.focus()
    popup.wait_for(timeout=3000)
    assert p.locator('.source-summary-scope').bounding_box()['x'] < host.bounding_box()['x'] < p.locator('.source-summary-inventory').bounding_box()['x']
    assert p.locator('.source-actions > :last-child').get_attribute('id')=='source-action-menu'
    assert not p.locator('#source-summary button.source-transfer-drain-action').count()
    metric=host.locator('select')
    assert metric.locator('option').all_text_contents()==['Porcentagem','Arquivos','Tamanho']
    metric.select_option('objects')
    assert '%' not in host.inner_text()
    metric.select_option('bytes')
    assert 'B' in host.inner_text()
    metric.select_option('percent')
    controls['source_summary']['storage_class_sizes']=[
        dict(storage_class='STANDARD',objects=14,bytes=0),
        dict(storage_class='GLACIER',objects=28,bytes=1024)]
    p.evaluate('''async()=>{apiReadCache.clear();await loadSummary()}''')
    assert host.locator('li').all_inner_texts()==['33,33%','66,67%']
    for width in (1440,900,375):
        p.set_viewport_size({'width':width,'height':900})
        assert p.locator('.source-summary-layout').evaluate('el=>el.scrollWidth<=el.clientWidth+1'), width
    assert not errors


def test_source_storage_class_unknown_and_zero_are_not_confused(console):
    p, requests, errors, _old, controls = console
    controls['source_summary'] = dict(source_id=34, objects=0, bytes=0, object_states={},
        discovery=dict(status='DISCOVERED'), pipeline=dict(status='NOT_STARTED'),
        storage_class_sizes=[dict(storage_class='STANDARD', objects=0, bytes=0),
                             dict(storage_class='GLACIER', bytes=12)])
    p.evaluate('''async()=>{apiReadCache.clear();await loadSummary()}''')
    tiers = p.locator('#source-summary .source-tier-distribution')
    assert 'Distribuição por classe S3 indisponível' in tiers.inner_text()
    controls['source_summary']['storage_class_sizes'].pop()
    p.evaluate('''async()=>{apiReadCache.clear();await loadSummary()}''')
    assert 'Nenhum arquivo no inventário.' in tiers.inner_text()
    controls['source_summary']['storage_class_sizes'] = []
    p.evaluate('''async()=>{apiReadCache.clear();await loadSummary()}''')
    assert 'Distribuição por classe S3 indisponível' in tiers.inner_text()
    assert not errors


def test_complete_page_closing_inventory_aborts_class_summary_read(console):
    p,_requests,errors,_old,_controls=console
    p.evaluate('''()=>{const original=RaijinPanelReads.fetchLong;window.inventoryClassSignals=[];
      RaijinPanelReads.fetchLong=(path,options)=>String(path).includes('/api/sources/34/summary?operational=true')
        ?(inventoryClassSignals.push(options.signal),new Promise(()=>{})):original(path,options);
      void openDiscoveredObjectsModal()}''')
    p.wait_for_function('inventoryClassSignals.length===1')
    assert p.locator('#discovered-objects-modal').is_visible()
    p.evaluate('closeDiscoveredObjectsModal()')
    assert p.evaluate('inventoryClassSignals[0].aborted')
    assert not errors


def test_complete_page_closed_inventory_does_not_request_objects(console):
    p,requests,errors,_old,_controls=console
    assert not p.locator('#discovered-objects-modal').is_visible()
    start=len(requests)
    p.evaluate('async()=>{await loadInventory()}')
    assert not [r for r in requests[start:] if r['method']=='GET' and r['path']=='/api/sources/34/inventory']
    assert not errors


def test_complete_page_inventory_accepts_real_keyset_response(console):
    p,_requests,errors,_old,_controls=console
    p.evaluate('()=>{void openDiscoveredObjectsModal()}')
    p.wait_for_selector('#inventory tbody tr')
    assert p.locator('#discovered-objects-modal').is_visible()
    assert p.locator('#inventory button[onclick^="changeInventoryPage"]').last.is_enabled()
    assert not errors


def test_inventory_locale_keeps_literal_key_and_open_object_without_refetch(console):
    p,_,errors,_,_=console
    p.evaluate("closeModal('#wave-configurations-modal')")
    reads=[]
    item={'id':123,'source_id':34,'key':'Concluído','state':'DISCOVERED','size_bytes':10,
          'storage_class':'STANDARD','oci_status':'MISSING','integrity':{},'metadata':{},'tags':{}}
    def respond(route):
        path=urlsplit(route.request.url).path
        reads.append(path)
        route.fulfill(json=item if path.endswith('/123') else {'items':[item],'next_cursor':None})
    p.route('**/api/sources/34/inventory?**', respond)
    p.route(re.compile(r'/api/objects/123(?:\?.*)?$'), respond)
    p.evaluate('openDiscoveredObjectsModal()')
    key=p.locator('#inventory [data-inventory-object]')
    key.focus()
    p.evaluate("setLanguage('en')")
    assert key.inner_text()=='Concluído'
    assert key.evaluate('node=>document.activeElement===node')
    assert 'Missing' in p.locator('#inventory tbody').inner_text()
    key.click()
    p.locator('#object-detail-content h3').first.wait_for()
    assert p.locator('#object-detail-content h3').first.inner_text()=='Integrity'
    p.evaluate("setLanguage('pt')")
    assert p.locator('#object-detail-content h3').first.inner_text()=='Integridade'
    assert p.locator('#object-detail-content b').inner_text()=='Concluído'
    p.evaluate('closeObjectDetailModal()')
    assert key.evaluate('node=>document.activeElement===node')
    assert reads==['/api/sources/34/inventory','/api/objects/123']
    assert not errors


def test_complete_page_object_detail_opens_and_closes_on_source_change(console):
    p,_requests,errors,_old,_controls=console
    p.route(re.compile(r'/api/objects/123(?:\?.*)?$'),lambda route:route.fulfill(json={
        'id':123,'source_id':34,'key':'test-object','state':'DISCOVERED','size_bytes':10,
        'integrity':{},'metadata':{},'tags':{}}))
    p.evaluate('()=>{void showObject(123)}')
    p.wait_for_function("document.querySelector('#object-detail-content').textContent.includes('test-object')")
    assert p.locator('#object-detail-modal').is_visible()
    p.evaluate("document.dispatchEvent(new Event('raijin:source-changed'))")
    assert not p.locator('#object-detail-modal').is_visible()
    assert not errors


def test_complete_page_object_detail_escape_cancels_pending_read(console):
    p,_requests,errors,_old,_controls=console
    p.evaluate('''()=>{const original=RaijinPanelReads.fetchLong;window.objectReadSignals=[];
      RaijinPanelReads.fetchLong=(path,options)=>String(path)==='/api/objects/123'
        ?(objectReadSignals.push(options.signal),new Promise(()=>{})):original(path,options);
      void showObject(123)}''')
    p.wait_for_function('objectReadSignals.length===1')
    p.keyboard.press('Escape')
    assert p.evaluate('objectReadSignals[0].aborted')
    assert not p.locator('#object-detail-modal').is_visible()
    assert not errors


def test_complete_page_inventory_escape_cancels_both_reads(console):
    p,_requests,errors,_old,_controls=console
    p.evaluate('''()=>{const original=RaijinPanelReads.fetchLong;window.inventoryReadSignals=[];
      RaijinPanelReads.fetchLong=(path,options)=>String(path).startsWith('/api/sources/34/inventory?')||String(path).startsWith('/api/sources/34/summary?')
        ?(inventoryReadSignals.push(options.signal),new Promise(()=>{})):original(path,options);
      void openDiscoveredObjectsModal()}''')
    p.wait_for_function('inventoryReadSignals.length===2')
    p.keyboard.press('Escape')
    assert p.evaluate('inventoryReadSignals.every(signal=>signal.aborted)')
    assert not p.locator('#discovered-objects-modal').is_visible()
    assert not errors


def test_complete_page_discovery_changes_opens_and_closes_on_context_change(console):
    p,_requests,errors,_old,_controls=console
    p.evaluate('()=>{void showDiscoveryChanges()}')
    assert p.locator('#discovery-changes-modal').is_visible()
    p.wait_for_function("document.querySelector('#discovery-changes-content').textContent.includes('Nenhuma alteração registrada')")
    p.evaluate("document.dispatchEvent(new Event('raijin:project-changed'))")
    assert not p.locator('#discovery-changes-modal').is_visible()
    assert not errors


def test_complete_page_recovers_source_summary_after_transient_failure(console):
    p, requests, errors, _old, controls = console
    controls['source_summary'] = dict(source_id=34,objects=42,bytes=1024,object_states={},
        discovery=dict(status='DISCOVERED'),pipeline=dict(status='NOT_STARTED'))
    p.evaluate('''async () => {apiReadCache.clear();await loadSummary()}''')
    details=p.locator('#source-summary .source-summary-inventory-details')
    assert 'Objetos: 42' in details.inner_text()
    controls['source_summary']['objects']=43
    controls['source_summary_failures']=1
    start=len(requests)
    p.evaluate('''async () => {apiReadCache.clear();await loadSummary().catch(()=>{})}''')
    assert 'Objetos: 42' in details.inner_text()
    p.wait_for_function("document.querySelector('#source-summary .source-summary-inventory-details')?.textContent.includes('Objetos: 43')",timeout=12000)
    reads=[r for r in requests[start:] if r['method']=='GET' and r['path']=='/api/sources/34/summary']
    assert len(reads)==2
    assert not errors


def test_complete_page_retry_reaches_real_source_summary_endpoint(console):
    p, _requests, errors, _old, controls = console
    p.evaluate('''async()=>{apiReadCache.clear();await loadSummary();window.summaryStatuses=[];
      const original=window.fetch;window.fetch=async(...args)=>{const response=await original(...args);
        if(String(args[0]).includes('/api/sources/34/summary'))summaryStatuses.push(response.status);return response}}''')
    before=p.locator('#source-summary .source-summary-inventory-details').inner_text()
    controls['source_summary_failures']=1
    p.evaluate('''async()=>{apiReadCache.clear();await loadSummary().catch(()=>{})}''')
    assert p.locator('#source-summary .source-summary-inventory-details').inner_text()==before
    p.wait_for_function('summaryStatuses.length>=2',timeout=12000)
    assert p.evaluate('summaryStatuses')==[503,200]
    assert not errors


def test_complete_page_waits_for_managed_summary_then_reads_real_endpoint(console):
    p, _requests, errors, _old, controls = console
    p.evaluate('''async()=>{apiReadCache.clear();await loadSummary();window.summaryStatuses=[];
      const original=window.fetch;window.fetch=async(...args)=>{const response=await original(...args);
        if(String(args[0]).includes('/api/sources/34/summary'))summaryStatuses.push(response.status);return response}}''')
    before=p.locator('#source-summary .source-summary-inventory-details').inner_text()
    controls['source_summary_waits']=1
    p.evaluate('''()=>{apiReadCache.clear();window.pendingSummary=loadSummary()}''')
    p.wait_for_function('summaryStatuses.length===1')
    assert p.evaluate('summaryStatuses')==[202]
    assert p.locator('#source-summary .source-summary-inventory-details').inner_text()==before
    assert p.locator('.source-summary-read-progress').count()==0
    p.wait_for_function('summaryStatuses.length>=2',timeout=12000)
    p.evaluate('pendingSummary')
    assert p.evaluate('summaryStatuses')==[202,200]
    assert not errors


@pytest.mark.parametrize('catalog',['unchanged','added','removed','empty','sizes-only'])
@pytest.mark.parametrize('selected',['','DEEP_ARCHIVE'])
def test_complete_page_keeps_valid_preview_and_filter_across_refresh(console,catalog,selected):
    p,requests,errors,_old,_controls=console
    p.locator('#dynamic-storage-class').select_option(selected)
    assert p.evaluate('storageClassValue()')==selected
    upload(p)
    assert p.locator('#wave-create-submit').is_enabled()
    before=len([r for r in requests if r['path'].endswith('/prioritized-import/preview')])
    with m.SessionLocal() as current:
        values={'unchanged':[dict(storage_class='DEEP_ARCHIVE',bytes=10**12)],
            'added':[dict(storage_class='DEEP_ARCHIVE',bytes=10**12),dict(storage_class='GLACIER',bytes=10)],
            'removed':[dict(storage_class='GLACIER',bytes=10)],'empty':[],
            'sizes-only':[dict(storage_class='DEEP_ARCHIVE',bytes=99)]}[catalog]
        current.get(m.Source,34).discovery_storage_classes_json=json.dumps(values)
        current.commit()
    for _ in range(3):
        refresh(p)
        assert p.locator('#wave-create-submit').is_enabled()
        assert p.locator('#dynamic-storage-class').input_value()==selected
        assert p.evaluate('raijinWaveCreationState.get().code')=='READY'
    assert before==len([r for r in requests if r['path'].endswith('/prioritized-import/preview')])
    assert not errors


@pytest.mark.parametrize('selected',['','DEEP_ARCHIVE'])
def test_complete_page_queues_next_1288_files_until_shared_slots_are_available(console,selected):
    p,requests,errors,old_run,_controls=console
    p.locator('#dynamic-storage-class').select_option(selected)
    upload(p)
    refresh(p)
    p.locator('#wave-create-submit').click()
    p.locator('#confirm-modal-submit').click()
    p.wait_for_function("document.querySelector('#wave-creation-card').classList.contains('hidden')")
    creation=[r for r in requests if r['method']=='POST' and r['path'].endswith('/waves/import-pipeline')]
    assert len(creation)==1 and creation[0]['status']==201
    assert json.loads(creation[0]['body'])['storage_class']==selected
    with m.SessionLocal() as current:
        runs=list(current.scalars(select(m.DynamicPipelineRun).order_by(m.DynamicPipelineRun.id)))
        old,new=runs
        # The source-shared import pool keeps the run scheduled while its
        # unactivated configuration is shown as QUEUED to the operator.
        assert old.id==old_run and new.status=='SCHEDULED'
        assert old.discovery_generation==1 and new.discovery_generation==2
        assert new.target_max_bytes==5*1024**4 and new.restore_days==3
        assert new.restore_tier=='BULK' and new.transfer_strategy=='AS_OBJECTS_AVAILABLE'
        assert new.selection_storage_class==selected
        assert current.scalar(select(func.count(m.ImportPipelineItem.id)).where(m.ImportPipelineItem.pipeline_run_id==new.id))==1288
        assert not current.scalar(select(m.Wave.id).where(m.Wave.pipeline_run_id==new.id).limit(1))
        assert current.scalar(select(func.count(m.Task.id)))==0
        config=m.wave_configurations.configuration_for_run(current,new)
        description=m.wave_configurations.describe(current,config,new.source)
        assert config.activated_at is None and description['status']=='QUEUED' and description['can_delete']
        assert len(m.import_pipeline_pool.active_waves(current,new))==2
        # No provider execution: simulate completion of the existing lane only
        # in this isolated DB, then exercise the real controller materializer.
        finish_waves(current,old)
        m.refresh_dynamic_pipeline_run(current,old)
        current.commit()
        assert old.status=='COMPLETED'
        created=m.materialize_dynamic_pipeline_horizon(current,m.runtime_settings(current),new)
        current.commit()
        assert len(created)==1
        assert current.scalar(select(func.count(m.ObjectRecord.id)).where(m.ObjectRecord.wave_id==created[0].id))==1288
        assert current.scalar(select(m.Wave.batch_job_id).where(m.Wave.pipeline_run_id==old_run).limit(1)).startswith('already-accepted-test-job-')
    assert not errors


def test_complete_page_missing_csv_and_consent_survive_refresh_but_remain_mandatory(console):
    p,requests,errors,_old,_controls=console
    upload(p,missing=True)
    assert p.locator('#wave-create-submit').is_disabled()
    assert p.locator('#wave-creation-readiness').get_attribute('data-reason')=='MISSING_CSV_REQUIRED'
    refresh(p)
    assert p.locator('#wave-create-submit').is_disabled()
    with p.expect_download():p.locator('[data-missing-download]').click()
    p.locator('[data-missing-accept]').check()
    p.wait_for_function("!document.querySelector('#wave-create-submit').disabled")
    refresh(p)
    assert p.locator('#wave-create-submit').is_enabled()
    p.locator('#wave-create-submit').click()
    p.locator('#confirm-modal-submit').click()
    p.wait_for_function("document.querySelector('#wave-creation-card').classList.contains('hidden')")
    creation=[r for r in requests if r['method']=='POST' and r['path'].endswith('/waves/import-pipeline')]
    assert len(creation)==1 and creation[0]['status']==201
    assert json.loads(creation[0]['body'])['accept_missing'] is True
    assert not errors


@pytest.mark.parametrize('failure',[False,True])
def test_full_console_preview_waits_for_late_result_or_explicit_retry(console, failure):
    p,requests,errors,_old,controls=console
    upload(p)
    p.clock.install()
    p.clock.pause_at(datetime.now(timezone.utc)+timedelta(seconds=1))
    controls['hold_preview']=True
    p.locator('#wave-creation-revalidate').click()
    p.wait_for_function("raijinWaveCreationState.get().code==='PREVIEW_PENDING'")
    assert p.locator('#wave-create-submit').is_disabled()
    note=p.locator('[data-panel-read-progress]')
    for elapsed, message in [(60001,None),(60000,'demorando'),(180000,'pendente')]:
        p.clock.fast_forward(elapsed)
        assert p.evaluate("raijinWaveCreationState.get().code")== 'PREVIEW_PENDING'
        assert p.locator('#wave-create-submit').is_disabled()
        if message:
            assert message in note.inner_text()
        else:
            assert not note.count()
    assert len(controls['held'])==1
    held=controls['held'][0]
    assert 'managed_read=true' in held.request.url
    controls['hold_preview']=False
    if failure:
        held.fulfill(status=503,json={'detail':'Prazo do banco excedido'},
                     headers={'X-Raijin-Error-Code':'DATABASE_READ_TIMEOUT'})
        p.wait_for_function("raijinWaveCreationState.get().code==='PREVIEW_FAILED'")
        assert 'Prazo do banco excedido' in p.locator('#import-pipeline-wave-preview').inner_text()
        assert p.locator('#wave-create-submit').is_disabled()
        assert p.locator('#wave-creation-revalidate').is_enabled()
        assert not note.count()
        p.locator('#wave-creation-revalidate').click()
    else:
        held.fulfill(json=dict(objects=1288,bytes=1288,missing=0,unavailable=0,filtered_out=0,
                               estimated_waves=1,storage_classes=[]))
    p.wait_for_function("raijinWaveCreationState.get().code==='READY'")
    assert not note.count()
    assert p.locator('#wave-create-submit').is_enabled()
    assert not any(r['path'].endswith('/waves/import-pipeline') for r in requests)
    assert not errors


def test_full_console_late_preview_cannot_override_newest_validation(console):
    p,requests,errors,_old,controls=console
    upload(p)
    controls['hold_preview']=True
    p.locator('#wave-creation-revalidate').click()
    p.wait_for_function("raijinWaveCreationState.get().code==='PREVIEW_PENDING'")
    assert len(controls['held'])==1
    controls['hold_preview']=False
    p.locator('#dynamic-wave-size').fill('4')
    p.locator('#dynamic-wave-size').dispatch_event('change')
    p.wait_for_function("raijinWaveCreationState.get().code==='READY'")
    controls['held'][0].fulfill(json=dict(objects=1284,bytes=1,missing=4,
        unavailable=0,filtered_out=0,estimated_waves=1,storage_classes=[]))
    p.evaluate('''async()=>{await new Promise(resolve=>setTimeout(resolve,50));}''')
    assert p.locator('#wave-create-submit').is_enabled()
    assert '1.288' in p.locator('#import-pipeline-wave-preview').inner_text()
    assert p.locator('[data-missing-download]').count()==0
    assert not errors


def test_final_preflight_rejects_objects_reserved_or_processed_after_preview(console):
    p,requests,errors,_old,_controls=console
    upload(p)
    with m.SessionLocal() as current:
        obj=current.scalar(select(m.ObjectRecord).where(m.ObjectRecord.object_key=='next-0000'))
        obj.state=m.ObjectState.TRANSFERRED
        current.commit()
    p.locator('#wave-create-submit').click()
    p.wait_for_function("raijinWaveCreationState.get().code==='OBJECTS_UNAVAILABLE'")
    assert p.locator('#wave-create-submit').is_disabled()
    assert 'Nada foi cadastrado' in p.locator('#wave-configuration-creation-message').inner_text()
    assert not any(r['path'].endswith('/waves/import-pipeline') for r in requests)
    assert p.locator('#import-pipeline-file').evaluate('el=>el.files[0].name')=='next.txt'
    with m.SessionLocal() as current:
        assert current.scalar(select(func.count(m.WaveCreationConfiguration.id)))==1
    assert not errors


def test_invalid_import_parameters_have_visible_block_without_losing_the_txt(console):
    p,requests,errors,_old,_controls=console
    upload(p)
    for selector,invalid,valid in [('#dynamic-restore-days','31','3'),
            ('#dynamic-wave-size','0','5'),('#dynamic-wave-size','11','5')]:
        p.locator(selector).fill(invalid)
        assert p.locator('#wave-create-submit').is_disabled()
        assert p.locator('#wave-creation-readiness').get_attribute('data-reason')=='INVALID_PARAMETERS'
        assert p.locator('#wave-creation-readiness').is_visible()
        p.locator(selector).fill(valid)
        p.wait_for_function("raijinWaveCreationState.get().code==='READY'")
    assert p.locator('#import-pipeline-file').evaluate('el=>el.files[0].name')=='next.txt'
    assert not any(r['path'].endswith('/waves/import-pipeline') for r in requests)
    assert not errors
@pytest.mark.parametrize('console', ['ADMIN'], indirect=True)
def test_p0_whole_source_confirmation(console):
    page, requests, errors, _, _ = console
    page.set_default_timeout(7000)
    with m.SessionLocal.begin() as db:
        db.get(m.RuntimeSettings, 1).continuous_transfer_drain_requested = False
    page.uncheck('#pipeline-filter-enabled')
    page.select_option('#import-pipeline-priority', '0')
    for lang, label in [('pt', 'Origem inteira'), ('en', 'Entire source')]:
        page.evaluate(f"setLanguage('{lang}')")
        page.click('#wave-create-submit')
        page.locator('#confirm-modal-message').get_by_text(label, exact=False).wait_for()
        if lang == 'pt':
            page.evaluate("finishConfirmation(false)")
            assert not any(r['path'].endswith('/waves/dynamic') for r in requests)
    with page.expect_response('**/waves/dynamic') as saved:
        page.click('#confirm-modal-submit')
    assert saved.value.ok, saved.value.text()
    body = saved.value.request.post_data_json
    assert body['pipeline_priority'] == 0 and body['express_scope'] == 'SOURCE'
    assert body['restore_tier'] == 'BULK'
    assert not errors
