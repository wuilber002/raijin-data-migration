"""Project-wave rendering and controls use real catalogs without rereading."""
import os
from pathlib import Path

import pytest

from test_console_locale_audit_browser import shell
from test_restore_statistics_browser import browser

pytestmark=pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER')!='1',reason='Opt-in Chromium')


def install_waves(page,language,scope='drain',catalog=None):
    page.evaluate('(language)=>setLanguage(language)',language)
    html=Path('app/static/index.html').read_text()
    page.evaluate("""scope=>{
      window.$=selector=>document.querySelector(selector);
      window.projectId=2;window.selected=()=>projectId;window.calls=[];
      window.projectWaves=document.createElement('section');
      projectWaves.id='migration-project-waves';
      document.querySelector('#view-migrations').append(projectWaves);
      document.querySelectorAll('.view').forEach(node=>node.classList.toggle('active',node.id==='view-migrations'));
      window.model={project_id:2,waves:[{id:2000,source_id:7,source_name:'Salvar',name:'Fechar',
        status:'RESTORED',objects:1234,bytes:2048,restore_tier:'BULK'}],
        sources:[{id:7,name:'Salvar'},{id:8,name:'Atualizar'}],
        next_page:{after_source:7,after_id:2000},
        statistics_preparing_sources:[7],statistics_unavailable_sources:[7],statistics_stale_sources:[7],
        transfer_drain:{requested:scope==='project',blocked_by_global:scope==='global'}};
      window.api=(path,options={})=>{
        const call={path,options};calls.push(call);
        if(options.method==='POST')return new Promise((resolve,reject)=>Object.assign(call,{resolve,reject}));
        if(window.readFailure)return Promise.reject(Error(readFailure));
        const second=path.includes('after_id=2000');
        const result=structuredClone(model);
        if(second){result.waves[0].id=2001;result.next_page=null;}
        return window.deferRead?new Promise((resolve,reject)=>Object.assign(call,{resolve:()=>resolve(result),reject})):
          Promise.resolve(result);
      };
    }""",scope)
    for name in ['fmt','bytes']:
        page.add_script_tag(content=next(line for line in html.splitlines() if line.startswith('const '+name+' =')))
    page.add_script_tag(content=next(line for line in html.splitlines() if line.startswith('const modalStack=')))
    page.add_script_tag(content=next(line for line in html.splitlines() if line.startswith('let confirmationResolver=')))
    start=html.index('async function confirmLocalizedAction(')
    page.add_script_tag(content=html[start:html.index('function openAwsSecretTemplateModal(',start)])
    start=html.index('function dismissNotification(')
    page.add_script_tag(content=html[start:html.index('function sayProjectMoveComplete(',start)])
    page.add_style_tag(path='app/static/button-tooltips.css')
    page.add_script_tag(path='app/static/button-tooltips.js')
    page.add_script_tag(path='app/static/console-panel-reads.js')
    if catalog:
        page.evaluate("""()=>{
          window.actualWaveTranslator=window.t;
          window.t=(key,values)=>key.startsWith('projectWaveUI.')?key:actualWaveTranslator(key,values);
          window.raijinI18nReady=new Promise((resolve,reject)=>{
            window.finishWaveCatalog=()=>{window.t=actualWaveTranslator;resolve()};
            window.failWaveCatalog=()=>reject(Error('Catalog unavailable'));
          });
        }""")
    start=html.index('    let localizeProjectWaves;')
    page.add_script_tag(content=html[start:html.index('    const originalProjectSummary=show;',start)])
    page.evaluate('loadProjectWaves()')
    page.locator('#project-waves-source-filter').wait_for()
    return page


@pytest.mark.parametrize('initial,target',[('en','pt'),('pt','en')])
@pytest.mark.parametrize('width',[390,1440])
@pytest.mark.parametrize('owner',['#project-waves-source-filter','#project-transfer-drain','#project-waves-next'])
def test_live_table_retains_controls_literals_focus_and_metrics(shell,initial,target,width,owner):
    page=install_waves(shell,initial)
    page.set_viewport_size({'width':width,'height':950})
    page.locator(owner).focus()
    page.evaluate("""owner=>{
      window.waveOwner=document.querySelector(owner);
      window.waveTable=projectWaves.querySelector('table');
      window.waveRow=projectWaves.querySelector('tbody tr');
    }""",owner)
    page.evaluate('(language)=>setLanguage(language)',target)
    assert page.locator(owner).evaluate('node=>node===waveOwner&&node===document.activeElement')
    assert page.locator('#migration-project-waves table').evaluate('node=>node===waveTable')
    assert page.locator('#migration-project-waves tbody tr').evaluate('node=>node===waveRow')
    assert page.locator('[data-project-wave-value=objects]').inner_text()==page.evaluate('fmt(1234)')
    assert page.locator('[data-project-wave-value=bytes]').inner_text()==page.evaluate('bytes(2048)')
    assert page.locator('tbody td').nth(0).inner_text()=='Salvar'
    assert page.locator('tbody td').nth(1).inner_text()=='#2000 · Fechar'
    assert page.locator('#project-waves-source-filter option[value="7"]').inner_text()=='Salvar'
    assert page.locator('#project-waves-source-filter option[value="8"]').inner_text()=='Atualizar'
    assert page.locator('[data-project-wave-value=transfer]').inner_text()==page.evaluate("t('migrationDisplay.awaitingTransfer')")
    assert page.locator('.project-wave-pages [role=status]').inner_text()==page.evaluate(
        "t('projectWaveUI.page',{number:fmt(1)})")
    assert page.locator('#migration-project-waves thead th').all_text_contents()==page.evaluate(
        "()=>['Source','Onda','Estado','Objetos','Tamanho','Tier de restore','Transferência'].map(key=>t(key))")
    assert page.evaluate('calls.length')==1


@pytest.mark.parametrize('initial,target',[('en','pt'),('pt','en')])
def test_pending_next_page_keeps_cursor_and_locale_only_work_is_not_a_read(shell,initial,target):
    page=install_waves(shell,initial)
    page.evaluate('deferRead=true')
    page.locator('#project-waves-next').click()
    page.wait_for_function('calls.length===2')
    path=page.evaluate('calls[1].path')
    assert 'after_source=7&after_id=2000' in path
    page.evaluate('(language)=>setLanguage(language)',target)
    assert page.evaluate('calls.length')==2
    assert page.evaluate('projectWaves.wavePage.target.number')==2
    assert page.locator('tbody td').nth(1).inner_text()=='#2000 · Fechar'
    page.evaluate('calls[1].resolve()')
    page.wait_for_function("projectWaves.querySelector('tbody').textContent.includes('#2001')")
    assert page.locator('.project-wave-pages [role=status]').inner_text()==page.evaluate(
        "t('projectWaveUI.page',{number:fmt(2)})")
    assert page.evaluate('calls.length')==2


@pytest.mark.parametrize('initial,target',[('en','pt'),('pt','en')])
@pytest.mark.parametrize('message,key',[
    ('Falhou',None),('constructor',None),
    ('Migration project not found','projectMissing'),
    ('Source does not belong to this migration project','sourceMismatch'),
    ('Página de waves do projeto inválida.','invalidPage'),
    ('Página de ondas do projeto inválida.','invalidPage'),
])
def test_failed_read_retains_rows_and_warning_during_locale_switch(shell,initial,target,message,key):
    page=install_waves(shell,initial)
    page.evaluate('message=>{readFailure=message}',message)
    page.evaluate('loadProjectWaves()')
    warning=page.locator('.project-waves-read-error');warning.wait_for()
    page.evaluate('window.errorOwner=projectWaves.querySelector(".project-waves-read-error")')
    page.locator('#project-waves-source-filter').focus()
    page.evaluate('(language)=>setLanguage(language)',target)
    expected=page.evaluate("key=>t('projectWaveUI.'+key)",key) if key else message
    assert warning.inner_text()==page.evaluate(
        "details=>t('projectWaveUI.readError',{details})",expected)
    assert warning.evaluate('node=>node===errorOwner')
    assert page.locator('tbody td').nth(1).inner_text()=='#2000 · Fechar'
    assert page.evaluate('calls.length')==2
    page.evaluate("readFailure=null;loadProjectWaves()")
    assert warning.count()==0


@pytest.mark.parametrize('initial,target',[('en','pt'),('pt','en')])
def test_retained_totals_and_zero_keep_their_meaning_when_localized(shell,initial,target):
    page=install_waves(shell,initial)
    page.evaluate("model.waves[0]={...model.waves[0],objects:null,bytes:null,status:'PAUSED'};loadProjectWaves()")
    warning=page.locator('#migration-project-waves>.warning');warning.wait_for()
    page.evaluate('window.totalsOwner=projectWaves.querySelector(".warning")')
    page.evaluate('window.totalsObserved=projectWaves.wavePage.totals.get(2000).objects.observed')
    page.evaluate('(language)=>setLanguage(language)',target)
    assert page.locator('[data-project-wave-value=objects]').inner_text()==page.evaluate(
        "fmt(1234)+t('projectWaveUI.marker')")
    assert page.locator('[data-project-wave-value=bytes]').inner_text()==page.evaluate(
        "bytes(2048)+t('projectWaveUI.marker')")
    assert warning.evaluate('node=>node===totalsOwner')
    assert page.evaluate('projectWaves.wavePage.totals.get(2000).objects.observed===totalsObserved')
    assert ('Previous totals' if target=='en' else 'Totais anteriores') in warning.inner_text()
    assert page.locator('tbody td').nth(2).inner_text()=='PAUSED'
    assert page.evaluate('calls.length')==2
    page.evaluate('model.waves[0].objects=0;model.waves[0].bytes=0;loadProjectWaves()')
    assert page.locator('[data-project-wave-value=objects]').inner_text()=='0'
    assert warning.count()==0


@pytest.mark.parametrize('initial,target',[('en','pt'),('pt','en')])
@pytest.mark.parametrize('scope',['drain','project','global'])
@pytest.mark.parametrize('accepted',[False,True])
def test_project_action_confirmation_and_receipt_relocalize_without_replay(shell,initial,target,scope,accepted):
    page=install_waves(shell,initial,scope)
    button=page.locator('#project-transfer-drain');button.click()
    page.locator('#confirm-modal').wait_for(state='visible')
    page.evaluate('(language)=>setLanguage(language)',target)
    key={'drain':'confirmDrain','project':'confirmResume','global':'confirmGlobal'}[scope]
    assert page.locator('#confirm-modal-message').inner_text()==page.evaluate("key=>t('projectWaveUI.'+key)",key)
    assert page.evaluate('calls.length')==1
    page.evaluate('accepted=>finishConfirmation(accepted)',accepted)
    if not accepted:
        assert page.evaluate('calls.length')==1
        assert button.evaluate('node=>node===document.activeElement')
        return
    page.wait_for_function('calls.length===2')
    expected='/api/transfer-queue/resume' if scope=='global' else '/api/migration-projects/2/transfer/'+('drain' if scope=='drain' else 'resume')
    assert page.evaluate('calls[1].path')==expected and page.evaluate('calls[1].options.method')=='POST'
    page.evaluate('(language)=>setLanguage(language)',initial)
    assert page.evaluate('calls.length')==2
    page.evaluate("calls[1].resolve({state:'DRAINING',resumed:1234})")
    page.wait_for_function('calls.length===3')
    page.evaluate('(language)=>setLanguage(language)',target)
    assert page.locator('.notification-message').last.inner_text()==page.evaluate(
        "scope=>scope==='drain'?t('projectWaveUI.drainRequested',{state:'DRAINING'}):t('projectWaveUI.resumed',{count:fmt(1234)})",scope)
    assert page.evaluate('calls.length')==3


@pytest.mark.parametrize('initial,target',[('en','pt'),('pt','en')])
@pytest.mark.parametrize('outcome',['uncertain','refresh-failed','blocked'])
def test_project_control_feedback_separates_confirmation_refresh_and_hold(shell,initial,target,outcome):
    page=install_waves(shell,initial,'project')
    page.locator('#project-transfer-drain').click()
    page.evaluate('finishConfirmation(true)')
    page.wait_for_function('calls.length===2')
    page.evaluate("""outcome=>{
      if(outcome==='uncertain')calls[1].reject(Error('Falhou'));
      else{
        if(outcome==='refresh-failed')readFailure='Falhou';
        calls[1].resolve({state:'DRAINING',resumed:0,blocked_by_global:outcome==='blocked'});
      }
    }""",outcome)
    if outcome=='refresh-failed':
        page.wait_for_function('document.querySelectorAll(".notification").length===2')
    else:
        page.locator('.notification-message').wait_for()
    page.evaluate('(language)=>setLanguage(language)',target)
    key={'uncertain':'controlError','refresh-failed':'refreshFailed','blocked':'blockedGlobal'}[outcome]
    assert page.locator('.notification-message').last.inner_text()==page.evaluate(
        "key=>t('projectWaveUI.'+key,{details:'Falhou'})",key)
    assert page.evaluate('calls.length')==(2 if outcome=='uncertain' else 3)
    if outcome=='refresh-failed':
        assert page.locator('.project-waves-read-error').is_visible()


@pytest.mark.parametrize('phase',['confirmation','request'])
@pytest.mark.parametrize('scope',['drain','project','global'])
def test_changed_project_does_not_receive_old_action_or_feedback(shell,phase,scope):
    page=install_waves(shell,'en',scope)
    page.locator('#project-transfer-drain').click()
    if phase=='confirmation':
        page.evaluate('projectId=3;finishConfirmation(true)')
        assert page.evaluate('calls.length')==1
    else:
        page.evaluate('finishConfirmation(true)')
        page.wait_for_function('calls.length===2')
        page.evaluate("projectId=3;calls[1].resolve({state:'DRAINING',resumed:1})")
        assert page.evaluate('calls.length')==2
        assert page.locator('.notification').count()==0


@pytest.mark.parametrize('initial,target',[('en','pt'),('pt','en')])
def test_no_selection_and_first_load_notices_relocalize_without_reads(shell,initial,target):
    page=install_waves(shell,initial)
    page.evaluate('projectId=0;loadProjectWaves()')
    page.evaluate('(language)=>setLanguage(language)',target)
    assert page.locator('#migration-project-waves').inner_text()==page.evaluate("t('migrationDisplay.select')")
    assert page.evaluate('calls.length')==1
    page.evaluate("""()=>{
      projectId=3;model.project_id=3;deferRead=true;window.firstWaveRead=loadProjectWaves();
    }""")
    page.evaluate('(language)=>setLanguage(language)',initial)
    assert page.locator('.project-waves-loading').inner_text()==page.evaluate("t('migrationDisplay.loading')")
    assert page.evaluate('calls.length')==2
    page.evaluate('calls[1].resolve()')
    page.evaluate('firstWaveRead')


@pytest.mark.parametrize('initial,target',[('en','pt'),('pt','en')])
def test_slow_and_pending_notices_follow_locale_without_restarting_read(shell,initial,target):
    page=install_waves(shell,initial)
    page.evaluate("""()=>{
      window.waveTimers=new Map();let nextWaveTimer=100000;
      const schedule=window.setTimeout,cancel=window.clearTimeout;
      window.setTimeout=(fn,ms,...args)=>{
        if(ms===120000||ms===300000){const id=nextWaveTimer++;waveTimers.set(id,{fn,ms});return id;}
        return schedule(fn,ms,...args);
      };
      window.clearTimeout=id=>waveTimers.has(id)?waveTimers.delete(id):cancel(id);
      deferRead=true;window.slowWaveRead=loadProjectWaves();
    }""")
    for ms,key in [(120000,'slow'),(300000,'pending')]:
        page.evaluate('ms=>[...waveTimers.values()].find(timer=>timer.ms===ms).fn()',ms)
        notice=page.locator('.project-waves-read-progress')
        page.evaluate('(language)=>setLanguage(language)',target)
        assert notice.inner_text()==page.evaluate("key=>t('projectWaveUI.'+key)",key)
        page.evaluate('(language)=>setLanguage(language)',initial)
        assert notice.inner_text()==page.evaluate("key=>t('projectWaveUI.'+key)",key)
        assert page.evaluate('calls.length')==2
        assert page.evaluate('projectWavesReadController.signal.aborted') is False
    page.evaluate('calls[1].resolve()')
    page.evaluate('slowWaveRead')
    assert page.locator('.project-waves-read-progress').count()==0


@pytest.mark.parametrize('result',['resolve','reject'])
def test_late_catalog_repaints_error_and_pager_or_keeps_readable_fallback(shell,result):
    page=install_waves(shell,'pt',catalog=result)
    assert page.locator('.project-wave-pages [role=status]').inner_text()=='Page 1'
    page.evaluate("readFailure='Falhou';loadProjectWaves()")
    error=page.locator('.project-waves-read-error')
    assert error.inner_text()=='Project waves: Falhou'
    page.locator('#project-waves-next').focus()
    page.evaluate('window.lateWaveOwner=document.activeElement')
    page.evaluate('finishWaveCatalog()' if result=='resolve' else 'failWaveCatalog()')
    if result=='resolve':
        assert error.inner_text()==page.evaluate("t('projectWaveUI.readError',{details:'Falhou'})")
        assert page.locator('.project-wave-pages [role=status]').inner_text()==page.evaluate(
            "t('projectWaveUI.page',{number:fmt(1)})")
    else:
        assert error.inner_text()=='Project waves: Falhou'
    assert page.evaluate('lateWaveOwner===document.activeElement')
    assert page.evaluate('calls.length')==2


@pytest.mark.parametrize('initial,target',[('en','pt'),('pt','en')])
@pytest.mark.parametrize('count',[None,0])
def test_resume_task_count_retains_unknown_vs_zero(shell,initial,target,count):
    page=install_waves(shell,initial,'project')
    page.locator('#project-transfer-drain').click()
    page.evaluate('finishConfirmation(true)')
    page.wait_for_function('calls.length===2')
    page.evaluate('count=>calls[1].resolve(count==null?{}:{resumed:count})',count)
    page.wait_for_function('calls.length===3')
    page.evaluate('(language)=>setLanguage(language)',target)
    assert page.locator('.notification-message').last.inner_text()==page.evaluate(
        "count=>t('projectWaveUI.resumed',{count:count==null?t('projectWaveUI.unknown'):fmt(count)})",count)


@pytest.mark.parametrize('initial,target',[('en','pt'),('pt','en')])
@pytest.mark.parametrize('width',[390,1440])
@pytest.mark.parametrize('owner,key',[
    ('#project-transfer-drain','migrationDisplay.drainHelp'),
    ('.project-waves-header .help','migrationDisplay.headingHelp'),
    ('#project-waves-next','projectWaveUI.nextHelp'),
])
def test_help_stays_live_with_its_keyboard_owner_and_inside_viewport(shell,initial,target,width,owner,key):
    page=install_waves(shell,initial)
    page.set_viewport_size({'width':width,'height':950})
    control=page.locator(owner);control.focus()
    page.evaluate('owner=>{window.popupOwner=document.querySelector(owner)}',owner)
    page.evaluate('(language)=>setLanguage(language)',target)
    assert control.evaluate('node=>node===popupOwner&&node===document.activeElement')
    popup=page.locator('#raijin-context-tooltip' if '.help' in owner else '#raijin-button-tooltip')
    popup.wait_for(state='visible')
    assert page.evaluate('key=>t(key)',key) in ' '.join(popup.inner_text().split())
    assert not control.get_attribute('title')
    bounds=popup.bounding_box()
    assert bounds and bounds['x']>=0 and bounds['x']+bounds['width']<=width
    assert bounds['y']>=0 and bounds['y']+bounds['height']<=950
    assert page.evaluate('calls.length')==1
