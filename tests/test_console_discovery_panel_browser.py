"""Discovery focus, cancellation affordance and history stay scoped/stable."""

import json
import os
from pathlib import Path

import pytest

from test_console_panel_reads_browser import page, script

pytestmark = pytest.mark.skipif(os.getenv("RAIJIN_TEST_BROWSER") != "1", reason="Opt-in Chromium tests")


@pytest.fixture
def discovery(page):
    catalogs = {locale: json.loads(Path(f'app/static/locales/{locale}.json').read_text())
                for locale in ('en-US', 'pt-BR')}
    page.evaluate(r"""catalogs=> {
      window.locale='pt-BR';window.raijinLocale=()=>locale;
      window.t=(key,values={})=>(catalogs[locale][key]||key).replace(/{{(\w+)}}/g,(_,name)=>values[name]??'');
    }""", catalogs)
    page.evaluate("""() => {
      $('#test-panel').id='discovery-queue';window.focusedDiscoveryJobId=64;window.discoveryQueueRows=[];
      window.escape=value=>String(value??'').replaceAll('<','&lt;').replaceAll('"','&quot;');
      window.duration=value=>`${value}s`;window.discoveryModeLabel=value=>value;
      window.discoveryCheckpoint=value=>`${value.checkpoint_pages_completed} páginas`;
      window.discoveryMessages=value=>`<details class="discovery-messages"><summary>Mensagens</summary>${value.error}</details>`;
      window.rows=[{id:64,source_name:'Source one',source_id:3,mode:'REMOTE',state:'RUNNING',
        checkpoint_pages_completed:2,elapsed_seconds:10,attempts:1,error:'Retorno persistido'}];
      window.scrolls=0;HTMLElement.prototype.scrollIntoView=function(){scrolls+=1};
      window.api=async path=>{calls.push(path);return rows};
    }""")
    script(page, "console-panel-reads.js")
    script(page, "console-discovery-panel.js")
    return page


def test_discovery_pages_with_both_error_helpers_and_repeated_source(discovery):
    script(discovery, "list-pagination.js")
    shell = Path('app/static/index.html').read_text()
    discovery.add_script_tag(content=(
        shell[shell.index('function discoveryCheckpoint('):shell.index('let discoveryQueueRows=')]
        + shell[shell.index('function discoveryErrorText('):shell.index('async function submitDiscovery(')]))
    assert discovery.evaluate("""() => {
      window.fmt=String;window.bytes=String;focusedDiscoveryJobId=0;
      window.api=async path=>{
        const page=Number(new URL(path,'http://test').searchParams.get('page'));
        if(window.fail)throw Error('timeout');
        return {page,pages:3,items:Array.from({length:page===3?1:6},(_,i)=>({
          ...rows[0],id:13-(page-1)*6-i,state:i?'SUCCEEDED':'FAILED',error:i?'':'AccessDenied'
        }))};
      };
      return raijinRefreshDiscoveryQueuePanel();
    }""")
    assert discovery.locator('tbody tr').count() == 6
    assert 'AccessDenied' in discovery.locator('#discovery-job-13').inner_text()
    for action, number in [('next', 2), ('last', 3), ('prev', 2), ('first', 1)]:
        discovery.click('#discovery-' + action)
        discovery.wait_for_function(f"document.querySelector('#discovery-page').textContent==='{number}/3'")
        assert discovery.locator('tbody tr').count() == (1 if number == 3 else 6)
    discovery.evaluate('window.fail=true')
    discovery.click('#discovery-next')
    discovery.wait_for_selector('.raijin-page-notice button:visible')
    assert discovery.inner_text('#discovery-page') == '1/3'
    assert discovery.locator('#discovery-job-13').count() == 1


def test_locale_switch_relabels_queue_checkpoints_and_popups_without_read(discovery):
    page = discovery
    shell = Path('app/static/index.html').read_text()
    page.add_script_tag(content=shell[shell.index('function discoveryCheckpoint('):shell.index('let discoveryQueueRows=')])
    page.evaluate("""() => {
      window.fmt=String;window.bytes=value=>value+' B';
      rows=[{...rows[0],mode:'INTELLIGENT_TIERING_ARCHIVE_PROBE',checkpoint_recorded_at:'now',
             objects_observed:7,target_objects:10,estimated_seconds_remaining:12}];
      return raijinRefreshDiscoveryQueuePanel();
    }""")
    stop = page.locator('[data-cancel-discovery-job]')
    stop.focus()
    page.evaluate("locale='en-US';document.dispatchEvent(new Event('raijin:language-changed'))")
    assert page.locator('th').first.inner_text() == 'Last run'
    assert '7 objects classified out of 10 initial candidates' in page.locator('.discovery-checkpoint').inner_text()
    assert page.locator('.discovery-checkpoint [data-popup-text]').get_attribute('data-popup-text').startswith('Estimated time')
    assert page.locator('[data-discovery-history-job]').get_attribute('data-tooltip-description') == 'Open the complete discovery history for this source.'
    assert page.locator('[data-cancel-discovery-job]:focus').count() == 1
    assert stop.inner_text() == 'Stop'
    assert page.locator('#discovery-queue [title]').count() == 0
    assert page.evaluate('calls.length === 1 && scrolls === 1')


def test_discovery_renders_all_fields_and_noop_preserves_focus_expansion_and_one_scroll(discovery):
    discovery.evaluate("raijinRefreshDiscoveryQueuePanel()")
    discovery.wait_for_function("scrolls===1")
    assert discovery.locator("th").all_inner_texts() == ["Última execução", "Origem", "Método", "Estado atual", "Checkpoint", "Tempo ativo", "Tentativas", "Mensagens", "Ação"]
    assert discovery.locator("[data-cancel-discovery-job='64']").count() == 1
    discovery.evaluate("$('#discovery-queue details').open=true;$('#discovery-queue summary').focus();$('#discovery-job-64').dataset.keep='yes';raijinRefreshDiscoveryQueuePanel()")
    assert discovery.locator("#discovery-job-64[data-keep=yes]").count() == 1
    discovery.evaluate("rows=[{...rows[0],elapsed_seconds:11}];raijinRefreshDiscoveryQueuePanel()")
    assert discovery.locator("#discovery-queue details").evaluate("node=>node.open")
    assert discovery.locator("#discovery-queue summary:focus").count() == 1
    assert discovery.evaluate("scrolls") == 1


def test_same_focus_shares_request_and_changed_focus_aborts_and_rejects_old_result(discovery):
    discovery.evaluate("""() => {
      window.finishes=[];window.signals=[];window.api=(path,options)=>new Promise(resolve=>{calls.push(path);finishes.push(resolve);signals.push(options.signal)});
      window.first=raijinRefreshDiscoveryQueuePanel();window.second=raijinRefreshDiscoveryQueuePanel();
    }""")
    assert discovery.evaluate("first===second && calls.length===1")
    discovery.evaluate("() => {focusedDiscoveryJobId=65;window.next=raijinRefreshDiscoveryQueuePanel()}")
    assert discovery.evaluate("signals[0].aborted")
    discovery.evaluate("finishes[1]([{...rows[0],id:65,source_name:'Source two'}]);next")
    discovery.evaluate("finishes[0](rows);first")
    assert discovery.locator("#discovery-job-65").count() == 1
    assert discovery.locator("#discovery-job-64").count() == 0
    assert discovery.evaluate("discoveryQueueRows[0].id") == 65


def test_failed_refresh_preserves_old_rows_and_uses_one_notice_and_retry_budget(discovery):
    discovery.evaluate("raijinRefreshDiscoveryQueuePanel()")
    discovery.evaluate("api=async path=>{calls.push(path);throw Error('timeout')};raijinRefreshDiscoveryQueuePanel()")
    discovery.evaluate("raijinRefreshDiscoveryQueuePanel({background:true})")
    discovery.evaluate("raijinRefreshDiscoveryQueuePanel({background:true})")
    assert discovery.evaluate("calls.length") == 2
    assert discovery.locator("#discovery-job-64").count() == 1
    assert discovery.locator("[data-panel-read-error]").count() == 1
    discovery.evaluate("raijinSelectedProjectId='3';document.dispatchEvent(new CustomEvent('raijin:project-changed'))")
    assert discovery.locator("#discovery-job-64").count() == 1
    assert discovery.locator("[data-panel-read-error]").count() == 1


def test_removed_action_never_moves_keyboard_focus_to_a_different_jobs_cancel_button(discovery):
    discovery.evaluate("raijinRefreshDiscoveryQueuePanel()")
    discovery.evaluate("$('#discovery-queue [data-cancel-discovery-job]').focus();rows=[{...rows[0],id:66}];raijinRefreshDiscoveryQueuePanel()")
    assert discovery.locator("[data-cancel-discovery-job='66']").count() == 1
    assert discovery.locator("[data-cancel-discovery-job='66']:focus").count() == 0


def test_discovery_history_translates_open_dialog_without_another_read(discovery):
    page=discovery
    shell=Path('app/static/index.html').read_text()
    start=shell.index('function discoveryJobErrorText(')
    history=shell.index('let renderOpenedDiscoveryHistory=')
    page.add_script_tag(content=shell[start:shell.index('function discoveryMessageCopy(',start)]+
                        shell[history:shell.index('function discoveryModeLabel(',history)])
    catalogs={locale:json.loads(Path(f'app/static/locales/{locale}.json').read_text())
              for locale in ('en-US','pt-BR')}
    page.evaluate(r"""catalogs=>{
      window.locale='pt-BR';window.raijinLocale=()=>locale;
      window.t=(key,values={})=>(catalogs[locale][key]||key).replace(/{{(\w+)}}/g,(_,name)=>values[name]??'');
      window.openModal=id=>$(id).classList.remove('hidden');
      document.body.insertAdjacentHTML('beforeend','<section id="discovery-history-modal" class="hidden"><h2 id="discovery-history-title"></h2><div id="discovery-history-content"></div></section>');
      discoveryQueueRows=[{id:64,source_name:'Source one',history:[
        {id:63,state:'SUCCEEDED',completed_at:'2026-12-23T12:00:00Z'},
        {id:64,state:'FAILED',error:'AWS AccessDenied'}]}];
      openDiscoveryHistory(64);
    }""",catalogs)
    assert page.locator('#discovery-history-title').inner_text()=='Histórico do discovery — Source one'
    page.evaluate("locale='en-US';document.dispatchEvent(new Event('raijin:language-changed'))")
    assert page.locator('#discovery-history-title').inner_text()=='Discovery history — Source one'
    content=page.locator('#discovery-history-content').inner_text()
    assert 'Worker: not identified' in content
    assert 'Completed without an error message' in content
    assert 'AWS AccessDenied' in content
    assert page.evaluate('calls.length')==0


@pytest.fixture
def cancellation(discovery):
    page=discovery
    shell=Path('app/static/index.html').read_text()
    start=shell.index('async function confirmLocalizedAction(')
    page.add_script_tag(content=shell[start:shell.index('\n}',start)+2])
    start=shell.index('async function cancelDiscoveryFromQueue(')
    page.add_script_tag(content=shell[start:shell.index('\n}',start)+2])
    catalogs={locale:json.loads(Path(f'app/static/locales/{locale}.json').read_text())
              for locale in ('en-US','pt-BR')}
    page.evaluate(r"""catalogs=>{
      window.locale='pt-BR';window.uiText=key=>key;
      window.t=(key,values={})=>(catalogs[locale][key]||key).replace(/{{(\w+)}}/g,(_,name)=>values[name]??'');
      document.body.insertAdjacentHTML('beforeend','<p id="confirm-modal-message"></p><button id="confirm-modal-submit"></button>');
      window.ask=(message,{confirmLabel})=>new Promise(resolve=>{
        $('#confirm-modal-message').textContent=message;
        $('#confirm-modal-submit').textContent=confirmLabel;
        window.answer=resolve;
      });
      const button=document.createElement('button');button.dataset.cancelDiscoveryJob=64;
      window.pending=cancelDiscoveryFromQueue(button);
    }""",catalogs)
    return page


def test_cancel_discovery_translates_warning_without_sending_action(cancellation):
    page=cancellation
    assert 'Interromper o discovery #64' in page.locator('#confirm-modal-message').inner_text()
    page.evaluate("locale='en-US';document.dispatchEvent(new Event('raijin:language-changed'))")
    assert 'Committed checkpoints will be preserved' in page.locator('#confirm-modal-message').inner_text()
    assert page.locator('#confirm-modal-submit').inner_text()=='Stop job'
    page.evaluate('answer(false);pending')
    assert page.evaluate('calls.length')==0


@pytest.mark.parametrize("outcome", ["confirmed", "refresh_failed", "uncertain"])
@pytest.mark.parametrize("initial,target", [("pt-BR", "en-US"), ("en-US", "pt-BR")])
def test_cancel_discovery_feedback_stays_live_without_repeating_action(cancellation, outcome, initial, target):
    page=cancellation
    page.evaluate("""({outcome,initial})=>{
      locale=initial;document.dispatchEvent(new Event('raijin:language-changed'));
      window.notices=[];window.reads=[];
      window.say=(message,level)=>notices.push({message,level});
      window.api=path=>{calls.push(path);return new Promise((resolve,reject)=>{
        window.finishStop=()=>outcome==='uncertain'?reject(new Error('AWS RequestId-64')):resolve({});
      })};
      window.loadDiscoveryQueue=async()=>{reads.push('queue');if(outcome==='refresh_failed')throw new Error('offline')};
      window.loadSources=async()=>{reads.push('sources')};
      window.loadEvents=async()=>{reads.push('events')};
      answer(true);
    }""", {"outcome": outcome, "initial": initial})
    page.wait_for_function("typeof finishStop==='function'")
    page.evaluate("""target=>{
      locale=target;document.dispatchEvent(new Event('raijin:language-changed'));finishStop();
    }""", target)
    page.evaluate("pending")
    keys = {
        "confirmed": ["cancelled"],
        "refresh_failed": ["cancelled", "cancelRefreshFailed"],
        "uncertain": ["cancelUncertain"],
    }[outcome]
    for language in (target, initial):
        page.evaluate("""language=>{
          locale=language;document.dispatchEvent(new Event('raijin:language-changed'));
        }""", language)
        assert page.evaluate("notices.every(n=>typeof n.message==='function')") is True
        expected = page.evaluate(
            "keys=>keys.map(key=>t('migrationDiscovery.'+key,{id:64,details:'AWS RequestId-64'}))", keys)
        assert page.evaluate("notices.map(n=>n.message())") == expected
    assert page.evaluate("calls") == ["/api/discovery-jobs/64/cancel"]
    assert page.evaluate("reads") == (["queue"] if outcome == "uncertain" else ["queue", "sources", "events"])
    if outcome == "refresh_failed":
        assert page.evaluate("notices[1].level") == "warning"
    if outcome == "uncertain":
        assert page.evaluate("notices[0].level") is True
