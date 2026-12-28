"""Timeline labels localize in place, without rewriting provider evidence."""
import os
from pathlib import Path
import pytest
from test_console_locale_audit_browser import shell
from test_restore_statistics_browser import browser
from test_wave_report_metadata_locale_browser import metadata, open_report, install_metadata

pytestmark = pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER') != '1', reason='Opt-in Chromium')


def install_timeline(page):
    html = Path('app/static/index.html').read_text()
    page.add_script_tag(content=next(line for line in html.splitlines() if line.startswith('function reportDate(')))
    start = html.index('const waveTimelineDefaults =')
    page.add_script_tag(content=html[start:html.index('const waveReportTaskLabelBeforeRestoreRequirement=', start)])
    page.evaluate("""()=>{
      payload.timeline=[
        {code:'DISCOVERY',label:'Inventário',state:'UNKNOWN',at:null,
          detail:'A data da geração de inventário usada por esta wave não está persistida.'},
        {code:'WAVE',label:'Wave criada',state:'RECORDED',at:'2026-12-01T23:50:00Z',
          detail:'A wave foi registrada; isso não significa que restore ou cópia começaram.'},
        {code:'BATCH',label:'Job Batch',state:'PENDING',at:null,detail:'Job AWS private-job persistido.'},
        {code:'AVAILABILITY',label:'Disponibilidade restaurada',state:'IN_PROGRESS',at:null,
          detail:'1234 de 5678 objeto(s) observados disponíveis pelo HeadObject.'},
        {code:'TRANSFER',label:'Entrega no OCI',state:'FAILED',at:null,
          detail:'9007199254740993 copiado(s), 1234 adotado(s), de 9007199254742227 objeto(s).'},
        {code:'VALIDATION',label:'Validação de integridade',state:'NOT_REQUIRED',at:null,
          detail:'1234 verificado(s), 5678 com falha; auditoria explícita é separada da cópia normal.'},
        {code:'RESTORE',label:'Pedido de restore',state:'REAPPROVAL_REQUIRED',at:null,
          detail:'A cópia restaurada expirou antes da transferência; um novo restore exige aprovação.'},
        {code:'CUSTOM',label:'Salvar',state:'CUSTOM_STATE',at:null,detail:'Falhou'},
        {code:'CUSTOM',label:'<img id="timeline-injection">',state:'CUSTOM_STATE',at:null,detail:'Carregando…'}];
      const original=window.report;
      window.report=async id=>{const data=await original(id);if(data)renderWaveTimeline(data);return data};
    }""")
    return page


@pytest.mark.parametrize('width', [390,1440])
@pytest.mark.parametrize('initial,target', [('en','pt'),('pt','en')])
def test_timeline_retains_nodes_selection_and_precise_evidence(metadata, width, initial, target):
    page = install_timeline(metadata)
    page.set_viewport_size({'width':width,'height':900})
    page.evaluate('(language)=>setLanguage(language)', initial)
    open_report(page)
    root = page.locator('.wave-timeline')
    page.evaluate("""()=>{
      window.timelineNodes=[...document.querySelectorAll('.wave-timeline, .wave-timeline *')];
      window.rawEvidence=document.querySelectorAll('.wave-timeline tbody tr')[7].cells[3].firstChild;
      const selection=getSelection(),range=document.createRange();
      range.selectNodeContents(rawEvidence);selection.removeAllRanges();selection.addRange(range);
      window.beforeTimeline=JSON.stringify(payload);
      const root=document.querySelector('.wave-timeline');root.tabIndex=0;root.focus();
    }""")
    page.evaluate('(language)=>setLanguage(language)', target)
    assert page.evaluate("""()=>timelineNodes.every(node=>node.isConnected)&&
      document.querySelector('.wave-timeline')===document.activeElement""")
    assert page.evaluate("getSelection().toString()") == 'Falhou'
    assert page.evaluate('rawEvidence===document.querySelectorAll(".wave-timeline tbody tr")[7].cells[3].firstChild')
    assert root.locator('h3').inner_text() == page.evaluate("t('waveTimelineUI.title')")
    assert root.locator('th').all_text_contents() == page.evaluate(
        "()=>['step','state','time','evidence'].map(key=>t('waveTimelineUI.'+key))")
    for index, (code, state) in enumerate([
        ('DISCOVERY','UNKNOWN'),('WAVE','RECORDED'),('BATCH','PENDING'),
        ('AVAILABILITY','IN_PROGRESS'),('TRANSFER','FAILED'),
        ('VALIDATION','NOT_REQUIRED'),('RESTORE','REAPPROVAL_REQUIRED')]):
        row = root.locator('tbody tr').nth(index)
        assert row.locator('td').first.inner_text().endswith(page.evaluate("key=>t('waveTimelineUI.'+key)", code))
        assert row.locator('td').nth(1).inner_text() == page.evaluate("key=>t('waveTimelineUI.'+key)", state)
    assert page.evaluate("new Date(payload.timeline[1].at).toLocaleString(raijinLocale())") in root.inner_text()
    assert root.locator('tbody tr').nth(2).locator('td').nth(3).inner_text() == page.evaluate(
        "t('migrationWaveTimeline.batch',{job:'private-job'})")
    assert '9,007,199,254,740,993' in root.inner_text() if target == 'en' else '9.007.199.254.740.993' in root.inner_text()
    assert root.locator('tbody tr').nth(7).inner_text().endswith('Falhou')
    assert root.locator('tbody tr').nth(8).locator('td').first.text_content().endswith('<img id="timeline-injection">')
    assert page.locator('#timeline-injection').count() == 0
    assert page.evaluate('calls.length') == 1
    assert page.evaluate('JSON.stringify(payload)===beforeTimeline')


@pytest.mark.parametrize('target', ['en','pt'])
def test_cached_timeline_still_translates_after_failed_refresh(metadata, target):
    page = install_timeline(metadata)
    open_report(page)
    page.evaluate('()=>{window.retryTimeline=report(64).catch(()=>null)}')
    page.wait_for_function('calls.length===2')
    page.evaluate("()=>calls[1].reject(Error('Falhou'))")
    page.evaluate('()=>retryTimeline')
    page.evaluate('(language)=>setLanguage(language)', target)
    assert page.locator('.wave-timeline h3').inner_text() == page.evaluate("t('waveTimelineUI.title')")
    assert page.evaluate('calls.length') == 2


@pytest.mark.parametrize('result', ['resolve','reject'])
def test_timeline_has_readable_labels_before_catalog_readiness(shell, result):
    page = shell
    install_metadata(page, delayed=True)
    install_timeline(page)
    open_report(page)
    assert page.locator('.wave-timeline h3').inner_text() == 'Wave timeline'
    assert 'waveTimelineUI.' not in page.locator('.wave-timeline').inner_text()
    page.evaluate("()=>"+('resolveReportCatalog()' if result == 'resolve' else 'rejectReportCatalog()'))
    expected = page.evaluate("t('waveTimelineUI.title')") if result == 'resolve' else 'Wave timeline'
    assert page.locator('.wave-timeline h3').inner_text() == expected
