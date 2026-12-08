"""Whole production page + actual import HTTP routes, isolated DB, no cloud.

Unlike the small modal fixtures this loads every script, the real storage-class
controls, API wrappers, authentication observer and source-summary refresh.
"""
import json
import os
from datetime import datetime, timedelta, timezone
from pathlib import Path
from urllib.parse import urlsplit

import pytest
from sqlalchemy import func, select

from app import main as m
from test_maintenance_http import http_runtime, client_for
from test_wave_configurations import imported, finish_waves

pytestmark=pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER')!='1',reason='Opt-in Chromium tests')
ROOT=Path(__file__).resolve().parents[1]


@pytest.fixture
def console(http_runtime, monkeypatch):
    pw=pytest.importorskip('playwright.sync_api')
    monkeypatch.setattr(m,'release_dynamic_restore_horizon',lambda *_a,**_k:pytest.fail('No global scheduling in creation'))
    with m.SessionLocal() as current:
        project=m.MigrationProject(id=2,name='Test project')
        source=m.Source(id=34,name='test-source',s3_bucket='test-source',aws_region='us-east-1',
            destination_bucket='target',migration_project=project,status='DISCOVERED',discovery_generation=1,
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
        current.add_all(m.ObjectRecord(source_id=34,object_key=f'next-{i:04d}',size_bytes=2*1024**3,
            storage_class='DEEP_ARCHIVE',state=m.ObjectState.DISCOVERED) for i in range(1288))
        current.commit()
    client=client_for('OPERATOR')
    client.headers.pop('x-raijin-csrf-token')
    requests=[]
    controls={'hold_preview':False,'held':[]}
    with pw.sync_playwright() as p:
        browser=p.chromium.launch(headless=True,args=['--no-sandbox'])
        page=browser.new_page(viewport={'width':1440,'height':1000})
        page.set_default_timeout(10000)
        page.context.add_cookies([dict(name='raijin_csrf',value='csrf',url='http://raijin.test')])
        page.add_init_script("window.EventSource=class{addEventListener(){} close(){}};")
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
            if path.endswith('/prioritized-import/preview') and controls['hold_preview']:
                controls['held'].append(r)
                return
            core=path.startswith('/api/sources') or path in [
                '/api/auth/me','/api/settings','/api/migration-projects','/api/maintenance']
            if core:
                headers={k:v for k,v in r.request.headers.items() if k in ['content-type','x-raijin-csrf-token']}
                response=client.request(method,path+('?' + url.query if url.query else ''),
                    content=r.request.post_data,headers=headers)
                requests[-1]['status']=response.status_code
                return r.fulfill(status=response.status_code,body=response.content,
                    headers={k:v for k,v in response.headers.items() if k.lower() in [
                        'content-type','x-raijin-error-code','x-raijin-read-state','etag']})
            if path=='/api/flight-board/availability':return r.fulfill(json=dict(available=False))
            if path in ['/api/events','/api/tasks','/api/aws-connections','/api/oci/buckets','/api/aws-secrets']:
                return r.fulfill(json=[])
            return r.fulfill(json={})
        page.route('**/*',route)
        page.goto('http://raijin.test/?view=migrations&source=34')
        page.wait_for_function("window.raijinConsoleRole==='OPERATOR'&&window.raijinWaveCreationState&&window.raijinMissingImports")
        page.evaluate("showView('migrations',{load:false});")
        page.wait_for_function("String(selectedSource)==='34'")
        page.locator('#wave-configure-open').click()
        page.locator('#wave-configuration-new').click()
        assert page.locator('#wave-creation-method').input_value()=='import-pipeline'
        yield page,requests,errors,old_run,controls
        browser.close()
    client.close()


def upload(p, missing=False):
    content='\n'.join(f's3://test-source/next-{i:04d}' for i in range(1288))
    if missing:content+='\ns3://test-source/not-discovered'
    p.locator('#import-pipeline-wave-size').fill('5')
    p.locator('#import-pipeline-restore-days').fill('3')
    p.locator('#import-pipeline-file').set_input_files(dict(name='next.txt',mimeType='text/plain',buffer=content.encode()))
    p.wait_for_function("document.querySelector('#import-pipeline-wave-preview').textContent.includes('1.288')")


def refresh(p):
    p.evaluate('''async()=>{apiReadCache.clear();await loadSummary();await loadSources();}''')


@pytest.mark.parametrize('catalog',['unchanged','added','removed','empty','sizes-only'])
@pytest.mark.parametrize('selected',['','DEEP_ARCHIVE'])
def test_complete_page_keeps_valid_preview_and_filter_across_refresh(console,catalog,selected):
    p,requests,errors,_old,_controls=console
    p.locator('#import-pipeline-storage-class').select_option(selected)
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
        assert p.locator('#import-pipeline-storage-class').input_value()==selected
        assert p.evaluate('raijinWaveCreationState.get().code')=='READY'
    assert before==len([r for r in requests if r['path'].endswith('/prioritized-import/preview')])
    assert not errors


@pytest.mark.parametrize('selected',['','DEEP_ARCHIVE'])
def test_complete_page_queues_next_1288_files_then_materializes_only_after_predecessor(console,selected):
    p,requests,errors,old_run,_controls=console
    p.locator('#import-pipeline-storage-class').select_option(selected)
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
        assert old.id==old_run and new.status=='QUEUED'
        assert old.discovery_generation==1 and new.discovery_generation==2
        assert new.target_max_bytes==5*1024**4 and new.restore_days==3
        assert new.restore_tier=='BULK' and new.transfer_strategy=='AS_OBJECTS_AVAILABLE'
        assert new.selection_storage_class==selected
        assert current.scalar(select(func.count(m.ImportPipelineItem.id)).where(m.ImportPipelineItem.pipeline_run_id==new.id))==1288
        assert not current.scalar(select(m.Wave.id).where(m.Wave.pipeline_run_id==new.id).limit(1))
        assert current.scalar(select(func.count(m.Task.id)))==0
        config=m.wave_configurations.configuration_for_run(current,new)
        assert config.activated_at is None and m.wave_configurations.describe(current,config,new.source)['can_delete']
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


def test_full_console_preview_timeout_explains_block_and_allows_explicit_retry(console):
    p,requests,errors,_old,controls=console
    upload(p)
    p.clock.install()
    p.clock.pause_at(datetime.now(timezone.utc)+timedelta(seconds=1))
    controls['hold_preview']=True
    p.locator('#wave-creation-revalidate').click()
    p.wait_for_function("raijinWaveCreationState.get().code==='PREVIEW_PENDING'")
    assert p.locator('#wave-create-submit').is_disabled()
    p.clock.fast_forward(60001)
    p.wait_for_function("raijinWaveCreationState.get().code==='PREVIEW_FAILED'")
    assert '60 segundos' in p.locator('#import-pipeline-wave-preview').inner_text()
    assert p.locator('#wave-create-submit').is_disabled()
    assert p.locator('#wave-creation-revalidate').is_enabled()
    controls['hold_preview']=False
    p.locator('#wave-creation-revalidate').click()
    p.wait_for_function("raijinWaveCreationState.get().code==='READY'")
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
    p.locator('#import-pipeline-wave-size').fill('4')
    p.locator('#import-pipeline-wave-size').dispatch_event('change')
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
    for selector,invalid,valid in [('#import-pipeline-restore-days','31','3'),
            ('#import-pipeline-wave-size','0','5'),('#import-pipeline-wave-size','11','5')]:
        p.locator(selector).fill(invalid)
        assert p.locator('#wave-create-submit').is_disabled()
        assert p.locator('#wave-creation-readiness').get_attribute('data-reason')=='INVALID_PARAMETERS'
        assert p.locator('#wave-creation-readiness').is_visible()
        p.locator(selector).fill(valid)
        p.wait_for_function("raijinWaveCreationState.get().code==='READY'")
    assert p.locator('#import-pipeline-file').evaluate('el=>el.files[0].name')=='next.txt'
    assert not any(r['path'].endswith('/waves/import-pipeline') for r in requests)
    assert not errors
