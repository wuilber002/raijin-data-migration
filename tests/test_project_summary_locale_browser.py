"""Project summary copy uses cached numeric evidence across locale changes."""
import os
from pathlib import Path

import pytest

from test_console_locale_audit_browser import shell
from test_restore_statistics_browser import browser

pytestmark=pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER')!='1',reason='Opt-in Chromium')


def install_summary(page,language):
    page.evaluate('(language)=>setLanguage(language)',language)
    html=Path('app/static/index.html').read_text()
    page.evaluate("""()=>{
      window.$=selector=>document.querySelector(selector);
      window.projectId=2;window.selected=()=>projectId;window.calls=[];
      window.summary=document.createElement('section');
      summary.id='migration-project-summary';document.querySelector('#view-migrations').append(summary);
      document.querySelectorAll('.view').forEach(node=>node.classList.toggle('active',node.id==='view-migrations'));
      window.projectSummaryReadController=null;window.syncSourceCreationProjectState=()=>{};
      const buttons=new Map();window.button=key=>{if(!buttons.has(key))buttons.set(key,document.createElement('button'));return buttons.get(key)};
      window.payload={name:'Salvar',status:'READY',source_count:1234,discovery_elapsed_seconds:3600,
        inventory:{objects:123456,bytes:4000000000,transferred_objects:1234,transferred_bytes:1000000000},
        waves:{total:2345},completion:{sources:[{source_name:'Fechar',attention:true,blockers:['Falhou']}]},
        cost:{one_time:1234.56,currency:'USD'},cost_read_model:{availability:'AVAILABLE'},
        read_model:{computed_at:'2026-12-25T12:00:00Z'}};
      window.api=async(path,options={})=>{
        calls.push({path,options});
        if(window.failSummary)throw Error('offline');
        if(window.deferSummary)return new Promise(resolve=>{window.finishSummary=()=>resolve(structuredClone(payload))});
        return structuredClone(payload);
      };
    }""")
    page.add_script_tag(path='app/static/duration-format.js')
    for prefix in ['const fmt =','const bytes =','function money(','const duration =']:
        lines=[line for line in html.splitlines() if line.startswith(prefix)]
        if lines:page.add_script_tag(content=lines[0])
    if not any(line.startswith('const duration =') for line in html.splitlines()):
        page.add_script_tag(path='app/static/duration-format.js')
        page.evaluate('window.duration=RaijinDuration.format')
    for name in ['projectSizePair','projectStatusTone','ensureProjectStateHelp','enhanceProjectDelivery']:
        page.add_script_tag(content=next(line for line in html.splitlines() if line.startswith('    function '+name+'(')))
    start=html.index('    let projectSummaryCache=null;')
    page.add_script_tag(content=html[start:html.index('    async function show(){',start)])
    page.add_script_tag(content=next(line for line in html.splitlines() if line.startswith('    async function show()')))
    page.add_script_tag(content=next(line for line in html.splitlines() if line.startswith('    const projectStateTooltipLayer=')))
    page.add_script_tag(content=next(line for line in html.splitlines() if line.startswith("    document.addEventListener('keydown',event=>{if(event.key==='Escape'&&projectStateTooltipOwner)")))
    page.add_script_tag(content=next(line for line in html.splitlines() if line.startswith("    document.addEventListener('mouseover',event=>{const target=projectStateHelpTarget")))
    page.add_script_tag(path='app/static/console-panel-reads.js')
    page.evaluate('show()')
    page.locator('.migration-project-summary').wait_for()
    return page


@pytest.mark.parametrize('initial,target',[('en','pt'),('pt','en')])
@pytest.mark.parametrize('width',[390,1440])
def test_summary_formats_retained_values_in_place_without_a_read(shell,initial,target,width):
    page=install_summary(shell,initial);page.set_viewport_size({'width':width,'height':950})
    help=page.locator('.migration-project-state-help');help.focus()
    page.evaluate("window.stateOwner=document.activeElement;window.summaryCard=summary.querySelector('.metric')")
    page.evaluate('(language)=>setLanguage(language)',target)
    assert help.evaluate('node=>node===stateOwner&&node===document.activeElement')
    assert page.locator('.migration-project-summary>.metric').first.evaluate('node=>node===summaryCard')
    assert page.locator('.migration-project-summary>.metric').nth(1).locator('b').inner_text()==page.evaluate('fmt(1234)')
    assert page.locator('.migration-project-summary>.metric').nth(2).locator('b').inner_text()==page.evaluate('fmt(2345)')
    assert 'Fechar (Falhou)' in page.locator('#migration-project-summary>p.warning').inner_text()
    assert page.locator('#migration-project-summary>p.warning').inner_text().startswith(page.evaluate("projectSummaryText('attention')"))
    assert page.locator('.migration-project-delivery-percent').nth(1).inner_text()==page.evaluate(
        "(25).toLocaleString(raijinLocale(),{minimumFractionDigits:2,maximumFractionDigits:2})+'%'")
    popup=page.locator('#raijin-project-state-tooltip')
    box=popup.bounding_box()
    assert box and box['x']>=0 and box['x']+box['width']<=width
    assert box['y']>=0 and box['y']+box['height']<=950
    assert popup.get_attribute('id') in help.get_attribute('aria-describedby').split()
    assert not help.get_attribute('title')
    assert page.evaluate('calls.length')==1


@pytest.mark.parametrize('initial,target',[('en','pt'),('pt','en')])
@pytest.mark.parametrize('availability,reason,key',[
    ('AVAILABLE',None,'costAccumulated'),('PREPARING',None,'costPreparing'),
    ('UNAVAILABLE',None,'costUnavailable'),('UNAVAILABLE','PROJECT_COST_READ_FAILED','costFailed'),
    ('DISABLED',None,'costDisabled'),('STALE',None,'costStale'),
])
def test_cost_states_and_amounts_follow_current_locale(shell,initial,target,availability,reason,key):
    page=install_summary(shell,initial)
    page.evaluate("""({availability,reason})=>{
      payload.cost_read_model={availability,reason_codes:reason?[reason]:[]};return show();
    }""",dict(availability=availability,reason=reason))
    page.evaluate('(language)=>setLanguage(language)',target)
    card=page.locator('.migration-project-summary>.metric').nth(5)
    assert card.locator('.migration-project-card-footer').inner_text()==page.evaluate("projectSummaryText('"+key+"')")
    assert card.locator('b').inner_text()==page.evaluate("money(1234.56,'USD')")
    assert page.evaluate('calls.length')==2


@pytest.mark.parametrize('initial,target',[('en','pt'),('pt','en')])
@pytest.mark.parametrize('state',['CONFIGURED','DISCOVERING','READY','RUNNING','PAUSED','COMPLETED','COMPLETED_WITH_ATTENTION','ARCHIVED','UNKNOWN'])
def test_project_state_help_and_archive_gate_keep_their_meaning(shell,initial,target,state):
    page=install_summary(shell,initial)
    page.evaluate('state=>{payload.status=state;return show()}',state)
    before=page.evaluate("button('archive').disabled")
    page.locator('.migration-project-state-help').focus()
    page.evaluate('(language)=>setLanguage(language)',target)
    assert page.locator('.migration-project-status-value').inner_text()==(
        page.evaluate("projectSummaryText('unknown')") if state=='UNKNOWN' else state.replace('_',' '))
    assert page.evaluate("button('archive').disabled")==before
    popup=page.locator('#raijin-project-state-tooltip')
    assert popup.is_visible()
    assert page.evaluate("projectSummaryText('legendTitle')") in popup.inner_text()
    assert page.evaluate("projectSummaryText('COMPLETED_WITH_ATTENTION')") in popup.inner_text()
    assert popup.locator('.status-tooltip-tag').all_text_contents()==[
        'CONFIGURED','DISCOVERING','READY','RUNNING','PAUSED','COMPLETED','COMPLETED WITH ATTENTION','ARCHIVED']
    assert page.evaluate('calls.length')==2


@pytest.mark.parametrize('initial,target',[('en','pt'),('pt','en')])
def test_failed_read_and_previous_values_keep_observation_time(shell,initial,target):
    page=install_summary(shell,initial)
    page.evaluate("""()=>{
      payload.waves.total=null;
      Object.assign(payload.inventory,{objects:null,bytes:null,transferred_objects:null,transferred_bytes:null});
      payload.incomplete_reason='SOURCE_SCOPE_LIMIT';return show();
    }""")
    page.evaluate('window.previousAt=summary.raijinSummaryLocale.data.previous_summary_at')
    page.evaluate("failSummary=true;show().catch(()=>{})")
    page.evaluate('(language)=>setLanguage(language)',target)
    assert page.evaluate('summary.raijinSummaryLocale.data.previous_summary_at===previousAt')
    assert page.locator('.project-summary-read-notice').inner_text()==page.evaluate(
        "projectSummaryText('previous',{date:new Date(previousAt).toLocaleString(raijinLocale())})")
    assert page.locator('.project-summary-scope-limit').inner_text()==page.evaluate("projectSummaryText('scopeLimit')")
    assert page.locator('.migration-project-summary>.metric').nth(2).locator('b').inner_text()==page.evaluate('fmt(2345)')
    assert page.evaluate('calls.length')==3


@pytest.mark.parametrize('initial,target',[('en','pt'),('pt','en')])
def test_pending_read_language_change_uses_only_current_snapshot(shell,initial,target):
    page=install_summary(shell,initial)
    page.evaluate('()=>{deferSummary=true;window.pendingSummary=show()}')
    page.evaluate('(language)=>setLanguage(language)',target)
    assert page.locator('.migration-project-summary>.metric').nth(1).locator('b').inner_text()==page.evaluate('fmt(1234)')
    assert page.evaluate('calls.length')==2
    page.evaluate('finishSummary()')
    page.evaluate('pendingSummary')
    assert page.evaluate('calls.length')==2


@pytest.mark.parametrize('initial,target',[('en','pt'),('pt','en')])
def test_state_popup_escape_keeps_focus_and_removes_its_description(shell,initial,target):
    page=install_summary(shell,initial)
    help=page.locator('.migration-project-state-help')
    help.focus()
    page.evaluate('(language)=>setLanguage(language)',target)
    assert help.get_attribute('aria-describedby')=='raijin-project-state-tooltip'
    page.keyboard.press('Escape')
    assert page.locator('#raijin-project-state-tooltip').is_hidden()
    assert help.evaluate('node=>node===document.activeElement')
    assert not help.get_attribute('aria-describedby')
    assert page.evaluate('calls.length')==1


@pytest.mark.parametrize('initial,target',[('en','pt'),('pt','en')])
def test_state_popup_scroll_is_not_reset_by_its_own_scroll_event(shell,initial,target):
    page=install_summary(shell,initial)
    page.set_viewport_size({'width':390,'height':350})
    page.locator('.migration-project-state-help').focus()
    popup=page.locator('#raijin-project-state-tooltip')
    assert popup.evaluate('node=>node.scrollHeight>node.clientHeight')
    popup.evaluate('node=>node.scrollTop=40')
    page.evaluate('()=>new Promise(resolve=>requestAnimationFrame(()=>requestAnimationFrame(resolve)))')
    assert popup.evaluate('node=>node.scrollTop')==40
    page.evaluate('(language)=>setLanguage(language)',target)
    assert popup.evaluate('node=>node.scrollTop')==40
    assert page.evaluate('calls.length')==1


@pytest.mark.parametrize('initial,target',[('en','pt'),('pt','en')])
@pytest.mark.parametrize('index',[1,2,3,4,5])
def test_other_card_help_relocalizes_while_open_without_losing_focus(shell,initial,target,index):
    page=install_summary(shell,initial);page.set_viewport_size({'width':390,'height':950})
    help=page.locator('.migration-project-summary>.metric').nth(index).locator('.with-help .help')
    help.focus()
    page.evaluate('window.cardHelpOwner=document.activeElement')
    page.evaluate('(language)=>setLanguage(language)',target)
    popup=page.locator('#raijin-context-tooltip');popup.wait_for(state='visible')
    assert help.evaluate('node=>node===cardHelpOwner&&node===document.activeElement')
    expected=help.get_attribute('data-help')
    assert expected in ' '.join(popup.inner_text().split())
    assert not help.get_attribute('title')
    box=popup.bounding_box()
    assert box and box['x']>=0 and box['x']+box['width']<=390
    assert page.evaluate('calls.length')==1
