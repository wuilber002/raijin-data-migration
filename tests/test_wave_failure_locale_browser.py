"""Persisted failure pages switch language without losing signed references."""
import os
from pathlib import Path

import pytest

from test_console_locale_audit_browser import shell
from test_restore_statistics_browser import browser
from console_freshness_browser import install_freshness

pytestmark = pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER') != '1', reason='Opt-in Chromium')


@pytest.fixture
def failures(shell):
    page = shell
    page.evaluate("""() => {
      window.calls=[];window.reopens=[];
      window.report=async id=>{reopens.push(id);return null};
      window.ref=n=>'reference-'+n+'.'+'a'.repeat(64);
      window.group=n=>({representative_id:n,objects:500,sample_queue_item_ids:[n,9007199254740991],
        signature:'b'.repeat(64),complete:n===29,
        evidence:{message:'<img id="unsafe-failure" src=x>',literal:'Carregando…'},
        evidence_file:{cursor:ref(n),filename:'wave-64-failure-'+n+'.json',
          size_bytes:'9223372036854775807',media_type:'application/json'}});
      window.point={protocol:2,wave_id:64,generation:'c'.repeat(32),source_version:44,
        sampled_at:'2026-12-04T03:00:00+00:00',sample_size:1000,group_count:2,
        limit:2,next:ref('next')};
      window.data={wave_id:64,transfer_failure_evidence:[group(30),group(29)],failure_pages:point};
      window.more={...point,items:[group(28),group(27)],next:null};
      window.api=(path,options)=>new Promise((resolve,reject)=>calls.push({path,options,resolve,reject}));
      document.querySelector('#wave-report-modal').classList.remove('hidden');
      document.querySelector('#wave-report-content').innerHTML=
        '<details class="wave-error-history" open><summary>History</summary></details>';
    }""")
    install_freshness(page)
    page.add_script_tag(path='app/static/button-tooltips.js')
    page.add_script_tag(path='app/static/wave-report-failure-pages.js')
    page.evaluate('RaijinWaveReportFailurePages.attach(data)')
    return page


def panel(page):
    return page.locator('.wave-report-failure-pages')


@pytest.mark.parametrize('width', [390, 1440])
@pytest.mark.parametrize('initial,target', [('en','pt'), ('pt','en')])
def test_cached_failure_page_keeps_focus_json_links_and_disclosures(failures, width, initial, target):
    page = failures
    page.set_viewport_size({'width':width,'height':900})
    page.evaluate('(locale)=>setLanguage(locale)', initial)
    root = panel(page)
    link = root.get_by_role('link').first
    link.focus()
    before_json = root.locator('pre').all_text_contents()
    href, filename = link.get_attribute('href'), link.get_attribute('download')
    page.evaluate("""()=>{window.retainedFailureNodes=[
      document.querySelector('.wave-report-failure-pages'),
      document.querySelector('.wave-report-failure-group'),
      document.querySelector('.wave-report-failure-group a'),
      document.querySelector('.wave-report-failure-pages [data-freshness]')]}""")
    page.evaluate('(locale)=>setLanguage(locale)', target)
    assert page.evaluate("""()=>retainedFailureNodes.every((node,index)=>node===[
      document.querySelector('.wave-report-failure-pages'),
      document.querySelector('.wave-report-failure-group'),
      document.querySelector('.wave-report-failure-group a'),
      document.querySelector('.wave-report-failure-pages [data-freshness]')][index])""")
    assert link.evaluate('(node)=>node===document.activeElement')
    assert link.get_attribute('href') == href
    assert link.get_attribute('download') == filename == 'wave-64-failure-30.json'
    assert ('9,223,372,036,854,775,807 bytes' if target == 'en' else '9.223.372.036.854.775.807 bytes') in link.inner_text()
    assert ('Latest 1,000' if target == 'en' else 'Últimos 1.000') in root.inner_text()
    assert '9007199254740991' in root.inner_text()
    assert root.locator('pre').all_text_contents() == before_json
    assert page.locator('#unsafe-failure').count() == 0
    assert root.evaluate('(node)=>node.open&&node.parentElement.open')
    assert page.evaluate('[calls.length,reopens.length]') == [0,0]
    assert root.locator('[title]:not([title=""])').count() == 0
    assert root.evaluate('(node)=>node.scrollWidth<=node.clientWidth+1')


@pytest.mark.parametrize('initial,target', [('en','pt'), ('pt','en')])
@pytest.mark.parametrize('outcome', ['pending','last','changed','invalid','file','continuation','unknown','empty-error'])
def test_next_page_status_is_live_without_replaying_the_read(failures, initial, target, outcome):
    page = failures
    page.evaluate('(locale)=>setLanguage(locale)', initial)
    root = panel(page)
    root.get_by_role('button',name=page.evaluate("t('waveFailurePages.next')"),exact=True).click()
    page.wait_for_function('calls.length===1')
    expected_key = {
        'pending':'loading','changed':'pointChanged','invalid':'invalidPage',
        'file':'invalidEvidence','continuation':'continuation','empty-error':'readFailed',
    }.get(outcome)
    if outcome == 'last':
        page.evaluate('calls[0].resolve(more)')
        page.wait_for_function("document.querySelector('.wave-report-failure-group a').download.includes('-28.')")
    elif outcome == 'unknown':
        page.evaluate("calls[0].reject(Object.assign(new Error('Private <detail>'),{status:503}))")
        page.wait_for_function("document.querySelector('.wave-report-failure-pages [role=status]').textContent==='Private <detail>'")
    elif outcome == 'empty-error':
        page.evaluate("calls[0].reject(new Error(''))")
    elif outcome != 'pending':
        page.evaluate("""outcome=>{
          if(outcome==='changed')more.generation='d'.repeat(32);
          if(outcome==='invalid')more.items=null;
          if(outcome==='file')more.items[0].evidence_file.cursor='https://invalid.test/';
          if(outcome==='continuation'){more.items=[group(32),group(31)]}
          calls[0].resolve(more);
        }""",outcome)
    if outcome != 'pending':
        page.wait_for_function("!document.querySelector('.wave-report-failure-pages button:last-child').disabled")
    body = root.locator('pre').first
    body.focus()
    before = root.locator('pre').all_text_contents()
    page.evaluate('(locale)=>setLanguage(locale)', target)
    assert body.evaluate('(node)=>node===document.activeElement')
    assert root.locator('pre').all_text_contents() == before
    if expected_key:
        assert root.locator('[role=status]').inner_text() == page.evaluate("(key)=>t('waveFailurePages.'+key)",expected_key)
    elif outcome == 'unknown':
        assert root.locator('[role=status]').inner_text() == 'Private <detail>'
    else:
        assert page.evaluate("t('waveFailurePages.last')") in root.locator('[role=status]').inner_text()
    assert page.evaluate('calls.length') == 1
    if outcome == 'pending':
        page.evaluate('calls[0].resolve(more)')
        page.wait_for_function("document.querySelector('.wave-report-failure-group a').download.includes('-28.')")
    assert root.get_by_role('button',name=page.evaluate("t('waveFailurePages.next')"),exact=True).is_disabled() == (outcome in ('pending','last','changed'))


@pytest.mark.parametrize('initial,target', [('en','pt'), ('pt','en')])
def test_failure_button_help_and_cached_navigation_keep_keyboard_owner(failures, initial, target):
    page = failures
    page.evaluate('(locale)=>setLanguage(locale)',initial)
    button = panel(page).locator('button').nth(2)
    button.focus()
    page.evaluate('(locale)=>setLanguage(locale)',target)
    assert button.evaluate('(node)=>node===document.activeElement')
    tooltip = page.locator('#'+button.get_attribute('aria-describedby').split()[0])
    assert page.evaluate("t('waveFailurePages.nextHelp')") in tooltip.inner_text()
    assert page.evaluate('calls.length') == 0
    button.click()
    page.evaluate('calls[0].resolve(more)')
    page.wait_for_function("!document.querySelector('.wave-report-failure-pages button:nth-child(2)').disabled")
    panel(page).get_by_role('button',name=page.evaluate("t('waveFailurePages.previous')"),exact=True).click()
    assert page.evaluate("t('waveFailurePages.page',{page:'1',groups:'2'})") == panel(page).locator('[role=status]').inner_text()
    assert page.evaluate('calls.length') == 1


@pytest.mark.parametrize('initial,target', [('en','pt'), ('pt','en')])
def test_individual_evidence_stays_open_and_downloads_remain_literal(failures, initial, target):
    page = failures
    page.evaluate("""() => {
      document.querySelector('.wave-report-failure-pages').remove();
      window.raijinFailureSummary=items=>[{...items[0],objects:1000,
        files:items.map(item=>item.evidence_file)}];
      RaijinWaveReportFailurePages.attach(data);
    }""")
    page.evaluate('(locale)=>setLanguage(locale)',initial)
    root = panel(page)
    summary = root.locator('.wave-report-failure-group details > summary')
    summary.click()
    links = root.get_by_role('link')
    before = links.evaluate_all('(nodes)=>nodes.map(node=>({href:node.href,download:node.download}))')
    page.evaluate('(locale)=>setLanguage(locale)',target)
    assert summary.evaluate('(node)=>node===document.activeElement&&node.parentElement.open')
    assert summary.inner_text() == page.evaluate("t('waveFailurePages.individual',{count:'2'})")
    assert root.locator('h4').inner_text() == page.evaluate(
        "(count)=>t('waveFailurePages.affected',{count})",'1,000' if target == 'en' else '1.000')
    assert links.evaluate_all('(nodes)=>nodes.map(node=>({href:node.href,download:node.download}))') == before
    assert all(value['download'] in text for value,text in zip(before,links.all_text_contents()))
    assert page.evaluate('[calls.length,reopens.length]') == [0,0]


@pytest.mark.parametrize('initial,target', [('en','pt'), ('pt','en')])
def test_locale_switch_after_cancelling_read_keeps_current_page(failures, initial, target):
    page = failures
    page.evaluate('(locale)=>setLanguage(locale)',initial)
    root = panel(page)
    root.get_by_role('button',name=page.evaluate("t('waveFailurePages.next')"),exact=True).click()
    page.wait_for_function('calls.length===1')
    root.locator(':scope > summary').click()
    page.wait_for_function('calls[0].options.signal.aborted')
    page.evaluate('(locale)=>setLanguage(locale)',target)
    root.locator(':scope > summary').click()
    page.evaluate('calls[0].resolve(more)')
    assert root.locator('[role=status]').inner_text() == page.evaluate("t('waveFailurePages.page',{page:'1',groups:'2'})")
    assert root.get_by_role('link').first.get_attribute('download') == 'wave-64-failure-30.json'
    assert page.evaluate('[calls.length,reopens.length]') == [1,0]


@pytest.mark.parametrize('initial,target', [('en','pt'), ('pt','en')])
@pytest.mark.parametrize('message,key,status', [
    ('Assinatura dos detalhes indisponível; nenhum reparo foi iniciado.','signatureUnavailable',503),
    ('A geração do relatório mudou; reabra seus detalhes.','generationChanged',409),
    ('O relatório exibido foi substituído; reabra seus detalhes.','replaced',409),
    ('O ponto do relatório mudou; reabra seus detalhes.','pointChanged',409),
    ('Detalhes fora da cobertura ativa; nenhum cálculo iniciado.','outsideCoverage',503),
    ('O proprietário ou tipo do relatório mudou; reabra seus detalhes.','ownerChanged',409),
    ('A assinatura mudou durante a leitura; reabra o relatório.','signingChanged',409),
    ('Referência de falhas inválida; reabra o relatório.','invalidReference',400),
    ('Wave not found','notFound',404),
])
def test_known_server_refusals_follow_the_selected_locale(failures, initial, target, message, key, status):
    page = failures
    page.evaluate('(locale)=>setLanguage(locale)',initial)
    root = panel(page)
    root.get_by_role('button',name=page.evaluate("t('waveFailurePages.next')"),exact=True).click()
    page.evaluate('([message,status])=>calls[0].reject(Object.assign(new Error(message),{status}))',[message,status])
    page.wait_for_function("!document.querySelector('.wave-report-failure-pages button:last-child').disabled")
    page.evaluate('(locale)=>setLanguage(locale)',target)
    assert root.locator('[role=status]').inner_text() == page.evaluate("(key)=>t('waveFailurePages.backend.'+key)",key)
    assert root.get_by_role('link').first.get_attribute('download') == 'wave-64-failure-30.json'
    assert root.locator('button').nth(2).is_disabled() == (status == 409)
    assert page.evaluate('calls.length') == 1
