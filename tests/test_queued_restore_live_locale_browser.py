"""Live restore facts localize without replacing literal identities or making reads."""
import os
import pytest
from test_console_locale_audit_browser import shell
from test_restore_statistics_browser import browser
from test_wave_report_metadata_locale_browser import metadata, install_metadata
from test_queued_restore_report_locale_browser import install_queued, open_queued

pytestmark = pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER') != '1', reason='Opt-in Chromium')


def install_live(page):
    install_queued(page)
    page.evaluate("""()=>{
      window.monitorPayload={wave_id:64,source_id:34,project_name:'Salvar',source_name:'Falhou',
        wave_name:'Carregando…',status:'FAILED',expiry_clock:{expires_at:'2026-12-28T00:00:00Z'},
        expiry_window:{pending_files:1234,pending_bytes:1234567890,untimed_files:0,
          last_expires_at:'2026-12-29T00:00:00Z'}};
      window.raijinMonitorWave=()=>monitorPayload;
      Object.assign(livePayload.waves[0],{project_name:'Salvar',source_name:'Falhou',wave_name:'Carregando…',
        status:'FAILED',task_kind:'POLL_RESTORE',task_state:'READY',failed_files:2,
        restore:{waiting_seconds:90,batch_job_id:'<img id="live-injection">',batch_status:'Carregando…',
          last_poll_at:'2026-12-25T12:00:00Z',poll_count:1234,next_attempt_at:'2026-12-25T12:10:00Z',
          requested_objects:1234,available_objects:1233,last_error:'Falhou',
          availability_polling:{method:'Carregando…',head_requests:1234,last_checked_objects:1233,
            last_elapsed_seconds:60,elapsed_seconds:3600,throttle_retries:2}}});
    }""")
    return page


@pytest.mark.parametrize('width', [390,1440])
@pytest.mark.parametrize('initial,target', [('en','pt'),('pt','en')])
def test_live_facts_relocalize_in_place_and_keep_customer_data(metadata, width, initial, target):
    page=install_live(metadata)
    page.set_viewport_size({'width':width,'height':900})
    page.evaluate('(language)=>setLanguage(language)',initial)
    open_queued(page)
    page.locator('#restore-open-source').focus()
    page.evaluate("""()=>{
      window.liveNodes=[...document.querySelectorAll('#queued-restore-identity *,#queued-restore-live *')];
      window.liveProvider=document.querySelector('[data-restore-identity=project]').firstChild;
      const range=document.createRange();range.selectNodeContents(liveProvider);
      const selection=getSelection();selection.removeAllRanges();selection.addRange(range);
      window.liveBefore=JSON.stringify([monitorPayload,livePayload]);
    }""")
    page.evaluate('(language)=>setLanguage(language)',target)
    assert page.evaluate('liveNodes.every(node=>node.isConnected)')
    assert page.locator('#restore-open-source').evaluate('(node)=>node===document.activeElement')
    assert page.evaluate('liveProvider===document.querySelector("[data-restore-identity=project]").firstChild')
    assert page.evaluate('getSelection().toString()')=='Salvar'
    assert page.locator('[data-restore-identity]').all_text_contents()==['Salvar','Falhou','(64) Carregando…']
    root=page.locator('#queued-restore-live')
    for key in ['waveState','transferredFiles','transferredData','failedFiles','taskState','waitingTime']:
        assert root.locator('[data-restore-metric='+key+'] > span').inner_text()==page.evaluate(
            "key=>t('queuedRestore.'+key)",key)
    assert root.locator('[data-restore-metric=transferredFiles] b').inner_text()==page.evaluate(
        "fmt(621)+' / '+fmt(1234)")
    assert root.locator('[data-restore-metric=waitingTime] b').inner_text()==page.evaluate('duration(90)')
    assert root.locator('[data-restore-field=awsStatus] > span').inner_text()=='Carregando…'
    assert root.locator('[data-restore-field=batchJob] > span').inner_text()=='<img id="live-injection">'
    assert page.locator('#live-injection').count()==0
    assert 'Falhou' in root.locator('.error').inner_text()
    assert root.locator('.restore-availability').inner_text()==page.evaluate(
        "t('queuedRestore.partAvailable',{available:fmt(1233),requested:fmt(1234)})")
    assert 'partial' in root.locator('.restore-availability').get_attribute('class').split()
    for key,value in [('lastPoll','2026-12-25T12:00:00Z'),('nextAttempt','2026-12-25T12:10:00Z'),
                      ('pendingExpiry','2026-12-28T00:00:00Z')]:
        assert root.locator('[data-restore-field='+key+'] > span').inner_text()==page.evaluate(
            "value=>new Date(value).toLocaleString(raijinLocale())",value)
    assert 'Carregando…' in root.locator('#restore-live-polling').inner_text()
    assert page.locator('#restore-report-polling').evaluate('(node)=>node.hidden')
    assert page.evaluate('JSON.stringify([monitorPayload,livePayload])===liveBefore&&calls.length===2')


@pytest.mark.parametrize('target', ['en','pt'])
@pytest.mark.parametrize('mode', ['zero','missing','complete','untimed','unknown','no-live-poll'])
def test_live_empty_values_and_expiry_rules_are_preserved(metadata, target, mode):
    page=install_live(metadata)
    page.evaluate("""mode=>{
      const row=livePayload.waves[0];
      if(mode==='zero'){
        row.transferred_files=0;row.transferred_bytes=0;row.failed_files=0;row.restore.waiting_seconds=0;
      }
      if(mode==='missing'){delete row.transferred_files;delete row.transferred_bytes}
      if(mode==='complete')row.restore.available_objects=row.restore.requested_objects;
      if(['untimed','unknown'].includes(mode)){
        monitorPayload.expiry_clock=null;
        monitorPayload.expiry_window.untimed_files=mode==='untimed'?1234:0;
      }
      if(mode==='no-live-poll')row.restore.availability_polling={};
    }""",mode)
    open_queued(page)
    page.evaluate('(language)=>setLanguage(language)',target)
    root=page.locator('#queued-restore-live')
    if mode=='zero':
        assert root.locator('[data-restore-metric=transferredFiles] b').inner_text()==page.evaluate(
            "fmt(0)+' / '+fmt(1234)")
        assert root.locator('[data-restore-metric=transferredData] b').inner_text().startswith('0 B /')
        assert root.locator('[data-restore-metric=failedFiles],[data-restore-metric=waitingTime]').count()==0
    elif mode=='missing':
        assert root.locator('[data-restore-metric=transferredFiles],[data-restore-metric=transferredData]').count()==0
    elif mode=='complete':
        assert root.locator('.restore-availability').inner_text()==page.evaluate("t('queuedRestore.allAvailable')")
        assert 'complete' in root.locator('.restore-availability').get_attribute('class').split()
    elif mode in ('untimed','unknown'):
        key='expiryUntimed' if mode=='untimed' else 'expiryUnknown'
        assert root.locator('[data-restore-field=pendingExpiry] > span').inner_text()==page.evaluate(
            "key=>t('restoreMonitor.'+key)",key)
    else:
        assert root.locator('#restore-live-polling > *').count()==0
        assert not page.locator('#restore-report-polling').evaluate('(node)=>node.hidden')
    assert page.evaluate('calls.length')==2


@pytest.mark.parametrize('role', ['ADMIN','OPERATOR','VIEWER'])
def test_live_identity_keeps_source_navigation_permissions(metadata, role):
    page=install_live(metadata)
    page.evaluate('role=>raijinConsoleRole=role',role)
    open_queued(page)
    button=page.locator('#restore-open-source')
    assert button.is_visible()==(role!='VIEWER')
    page.evaluate("()=>setLanguage('en')")
    assert button.is_visible()==(role!='VIEWER')
    if role=='VIEWER':
        button.evaluate('(node)=>node.click()')
    assert page.evaluate('calls.length')==2


@pytest.mark.parametrize('target', ['en','pt'])
@pytest.mark.parametrize('failure', ['denied','wrong-scope','invalid'])
def test_live_failed_refresh_keeps_valid_owned_facts(metadata, target, failure):
    page=install_live(metadata)
    open_queued(page)
    page.evaluate("""()=>{
      window.ownedLive=document.querySelector('[data-restore-metric=transferredFiles]');
      window.queuedRefresh=raijinQueuedRestore.open(64);
    }""")
    page.wait_for_function('calls.length===4')
    page.evaluate("""()=>{
      calls.slice(2).find(call=>call.path.includes('/waves/64/report')).resolve(restorePayload);
    }""")
    if failure=='denied':
        page.evaluate("""()=>calls.slice(2).find(call=>call.path.includes('/transfer-queue')).reject(
          Object.assign(Error('provider failure'),{status:403}))""")
    else:
        page.evaluate("""failure=>calls.slice(2).find(call=>call.path.includes('/transfer-queue')).resolve(
          failure==='wrong-scope'?{...livePayload,project_id:999}:{waves:'invalid'})""",failure)
    page.evaluate('()=>queuedRefresh')
    page.evaluate('(language)=>setLanguage(language)',target)
    assert page.evaluate('ownedLive===document.querySelector("[data-restore-metric=transferredFiles]")')
    assert page.locator('[data-restore-identity=project]').inner_text()=='Salvar'
    assert page.locator('[data-restore-metric=transferredFiles] > span').inner_text()==page.evaluate(
        "t('queuedRestore.transferredFiles')")
    assert page.evaluate('calls.length')==4


@pytest.mark.parametrize('result', ['resolve','reject'])
def test_live_facts_have_readable_defaults_before_catalog_readiness(shell, result):
    install_metadata(shell,delayed=True)
    page=install_live(shell)
    page.evaluate("()=>{monitorPayload.expiry_clock=null;monitorPayload.expiry_window.untimed_files=1234}")
    open_queued(page)
    root=page.locator('#queued-restore-live')
    assert 'queuedRestore.' not in root.inner_text() and 'restoreMonitor.' not in root.inner_text()
    assert root.locator('[data-restore-metric=transferredFiles] > span').inner_text()=='Transferred files'
    page.evaluate('()=>'+('resolveReportCatalog()' if result=='resolve' else 'rejectReportCatalog()'))
    expected=page.evaluate("t('queuedRestore.transferredFiles')") if result=='resolve' else 'Transferred files'
    assert root.locator('[data-restore-metric=transferredFiles] > span').inner_text()==expected
    assert page.locator('[data-restore-identity=project]').inner_text()=='Salvar'
    assert page.evaluate('calls.length')==2


@pytest.mark.parametrize('target', ['en','pt'])
def test_live_outside_queue_is_distinct_from_missing_values(metadata, target):
    page=install_live(metadata)
    page.evaluate("()=>{window.raijinMonitorWave=()=>null;livePayload.waves=[]}")
    open_queued(page)
    page.evaluate('(language)=>setLanguage(language)',target)
    assert page.evaluate("t('queuedRestore.outsideQueue')") in page.locator('#queued-restore-live').inner_text()
    assert page.locator('#queued-restore-live .metric').count()==0
    assert page.locator('#restore-open-source').is_disabled()
    assert page.locator('#queued-restore-identity').inner_text().count(page.evaluate("t('queuedRestore.unknown')"))==3
    assert page.evaluate('calls.length')==2


@pytest.mark.parametrize('target', ['en','pt'])
def test_live_long_names_and_provider_values_wrap_without_truncation(metadata, target):
    page=install_live(metadata)
    page.set_viewport_size({'width':390,'height':900})
    value='literal-'+'a'*500
    page.evaluate("""value=>{
      for(const row of [monitorPayload,livePayload.waves[0]]){
        row.project_name=value;row.source_name=value;row.wave_name=value;
      }
      livePayload.waves[0].restore.batch_job_id=value;
      livePayload.waves[0].restore.last_error=value;
    }""",value)
    open_queued(page)
    page.evaluate('(language)=>setLanguage(language)',target)
    assert page.locator('[data-restore-identity=project]').text_content()==value
    assert page.locator('[data-restore-field=batchJob] > span').text_content()==value
    for selector in ['#queued-restore-live','#queued-restore-identity']:
        assert page.locator(selector).evaluate('(node)=>node.scrollWidth<=node.clientWidth+1')
    assert page.evaluate('calls.length')==2


@pytest.mark.parametrize('kind,state,waiting,error_visible', [
    ('POLL_RESTORE','READY',True,True),('SUBMIT_BATCH_RESTORE','READY',True,True),
    ('TRANSFER_CONTINUOUS','READY',False,True),('POLL_RESTORE','RUNNING',False,True),
    ('POLL_RESTORE','FAILED',False,True),('TRANSFER_CONTINUOUS','SUCCEEDED',False,False),
])
def test_live_waiting_and_current_failure_guards_are_unchanged(metadata, kind, state, waiting, error_visible):
    page=install_live(metadata)
    page.evaluate("""({kind,state,error_visible})=>{
      const row=livePayload.waves[0];row.task_kind=kind;row.task_state=state;
      if(!error_visible)row.status='COMPLETED';
    }""",{'kind':kind,'state':state,'error_visible':error_visible})
    open_queued(page)
    root=page.locator('#queued-restore-live')
    assert root.locator('[data-restore-metric=waitingTime]').count()==int(waiting)
    assert root.locator('[data-restore-field=nextAttempt]').count()==int(waiting)
    assert root.locator('.error').count()==int(error_visible)
    assert page.evaluate('calls.length')==2
