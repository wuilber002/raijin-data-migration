"""Slow ticker reads are coalesced and do not erase confirmed alerts."""
import os
from pathlib import Path
from console_freshness_browser import install_freshness

import pytest

pytestmark = pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER') != '1', reason='Opt-in Chromium')


def test_ticker_coalesces_and_keeps_alerts_on_failure():
    playwright = pytest.importorskip('playwright.sync_api')
    html = Path('app/static/index.html').read_text()
    function = html[html.index('async function refreshOperationalMessages()'):html.index('let activeSettingsTopic=[];')]
    with playwright.sync_playwright() as runner:
        browser = runner.chromium.launch(headless=True)
        page = browser.new_page()
        page.evaluate('''() => {
          window.operationalMessages=['alerta anterior'];window.calls=[];
          window.setOperationalMessages=messages=>{window.operationalMessages=messages};
          window.updateOperationalMessages=(operations,platform,_obs,extra)=>{window.operationalMessages=[operations.tasks.ACTIONABLE_FAILED?'falhas: '+operations.tasks.ACTIONABLE_FAILED:'',platform?.available?'VM disponível':'',...extra].filter(Boolean)};
          window.RaijinPanelReads={fetchLong:(path,options)=>new Promise((resolve,reject)=>calls.push({path,options,resolve,reject}))};
        }''')
        page.add_script_tag(content='const operationalMessagesFlights={alerts:null,platform:null};const operationalStatusParts={alerts:null,platform:null,errors:{alerts:null,platform:null},seen:{alerts:false,platform:false}};'+function)
        page.evaluate('() => {window.read=refreshOperationalMessages();refreshOperationalMessages()}')
        assert page.evaluate('calls.length') == 2
        assert page.evaluate('calls[0].options.managedRead')
        assert not page.evaluate('calls[1].options.coordinated')
        page.evaluate("calls[0].resolve({tasks:{failed:3},transfers:{}})")
        page.wait_for_function("operationalMessages.includes('falhas: 3')")
        assert 'ticker.loading' in page.evaluate('operationalMessages')
        page.wait_for_function('calls.length===3')  # Alerts refresh even while VM remains pending.
        page.evaluate("calls[1].reject(Error('falha'));read")
        assert 'falhas: 3' in page.evaluate('operationalMessages')
        assert 'ticker.hostUnavailable' in page.evaluate('operationalMessages')
        page.wait_for_function('calls.length===4')
        page.evaluate('calls[2].reject(Error("falha"));calls[3].resolve({available:true})')
        page.wait_for_function("operationalMessages.includes('VM disponível')")
        assert 'falhas: 3' in page.evaluate('operationalMessages')
        assert 'VM disponível' in page.evaluate('operationalMessages')
        browser.close()


def test_ticker_works_with_real_long_read_coordinator():
    playwright = pytest.importorskip('playwright.sync_api')
    html = Path('app/static/index.html').read_text()
    function = html[html.index('async function refreshOperationalMessages()'):html.index('let activeSettingsTopic=[];')]
    with playwright.sync_playwright() as runner:
        browser = runner.chromium.launch(headless=True)
        page = browser.new_page()
        page.evaluate('''() => {
          window.operationalMessages=[];window.calls=[];
          window.setOperationalMessages=messages=>{window.operationalMessages=messages};
          window.updateOperationalMessages=(operations,platform)=>{window.result={operations,platform}};
          window.api=async(path,options)=>{calls.push({path,managed:!!options.managedRead,
            signal:options.signal instanceof AbortSignal,timeout:options.readTimeoutMs});
            return path.includes('alerts')?{tasks:{failed:3},transfers:{}}:{available:true}};
        }''')
        page.add_script_tag(content=Path('app/static/console-panel-reads.js').read_text())
        page.add_script_tag(content='const operationalMessagesFlights={alerts:null,platform:null};const operationalStatusParts={alerts:null,platform:null,errors:{alerts:null,platform:null},seen:{alerts:false,platform:false}};'+function)
        page.evaluate('refreshOperationalMessages()')
        assert page.evaluate('result.operations.tasks.ACTIONABLE_FAILED') == 3
        assert page.evaluate('calls.length') == 2
        assert page.evaluate('calls.every(item=>item.signal && item.timeout===0)')
        assert page.evaluate("calls.find(item=>item.path.includes('alerts')).managed")
        assert page.evaluate('operationalMessages') == []
        browser.close()


def test_ticker_shows_real_alert_before_vm_reply():
    playwright=pytest.importorskip('playwright.sync_api')
    html=Path('app/static/index.html').read_text()
    code=html[html.index('const operationalMessagesFlights='):html.index('let activeSettingsTopic=[];')]
    with playwright.sync_playwright() as runner:
        browser=runner.chromium.launch(headless=True)
        page=browser.new_page()
        install_freshness(page)
        page.evaluate('''() => {
          window.messages=[];window.calls=[];window.setOperationalMessages=v=>messages=v;window.fmt=String;
          window.backupHeadroomAlert=()=>null;window.raijinLocale=()=> 'pt-BR';
          window.RaijinHostSignals={service:()=>true};window.serviceLabel=v=>v;window.bytes=String;
          window.RaijinPanelReads={fetchLong:(path,options)=>new Promise((resolve,reject)=>calls.push({path,resolve,reject}))};
        }''')
        page.add_script_tag(content=code)
        page.evaluate('void refreshOperationalMessages()')
        assert page.evaluate('messages') == ['Consultando estado operacional.']
        page.evaluate('calls[0].resolve({tasks:{failed:2},transfers:{}})')
        page.wait_for_function("messages.some(x=>x.includes('2 tarefas com falha'))")
        assert 'Consultando estado operacional.' in page.evaluate('messages')
        page.evaluate('calls[1].resolve({available:true,services:{}})')
        page.wait_for_function("!messages.includes('Consultando estado operacional.')")
        assert len(page.evaluate('messages')) == 1
        browser.close()
