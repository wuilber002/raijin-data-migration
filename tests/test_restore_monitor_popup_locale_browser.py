"""Live monitor popups retain their keyboard owner and localized counter values."""
import os
from pathlib import Path
import pytest
from console_freshness_browser import install_freshness
from test_console_locale_audit_browser import shell
from test_restore_statistics_browser import browser, wave

pytestmark = pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER') != '1', reason='Opt-in Chromium')


def install_monitor(page, *, pending_catalog=False, large=False, large_files=False, with_metadata=False, queue_ready=True):
    html=Path('app/static/index.html').read_text()
    if pending_catalog:
        page.evaluate("""()=>{
          window.actualMonitorTranslator=window.t;window.t=key=>key;
          window.raijinI18nReady=new Promise((resolve,reject)=>{
            window.finishMonitorCatalog=()=>{window.t=actualMonitorTranslator;resolve()};
            window.failMonitorCatalog=()=>reject(Error('Catalog unavailable'));
          });
        }""")
    page.evaluate("""()=>{
      window.$=selector=>document.querySelector(selector);
      window.renderTransferQueue=()=>{};window.addRestoreAvailabilityIndicators=()=>{};
      window.showQueuedRestore=id=>{window.openedMonitorWave=id};
      window.raijinConsoleRole='OPERATOR';window.calls=[];
      document.querySelector('#view-queue').classList.add('active');
      document.querySelector('#view-migrations').classList.remove('active');
    }""")
    page.add_script_tag(path='app/static/duration-format.js')
    page.evaluate('window.duration=RaijinDuration.format')
    for name in ['fmt','bytes']:
        line=next(line for line in html.splitlines() if line.startswith('const '+name+' ='))
        page.add_script_tag(content=line.replace('const '+name+' =','window.'+name+' =',1))
    page.add_script_tag(path='app/static/s3-tier-icon.js')
    for name in ['waveMetricIcon','waveMetricBytes']:
        start=html.index('  function '+name+'(')
        page.add_script_tag(content=html[start:html.index('\n',start)])
    for marker in ['  // Day-to-day operations are two independent flows.',
                   '    const renderQueueBase=renderTransferQueue;']:
        start=html.index(marker)
        if marker.startswith('    const'):
            start=html.rfind('  (()=>{',0,start)
        page.add_script_tag(content=html[start:html.index('</script>',start)])
    page.evaluate("""({items,large,with_metadata})=>{
      window.monitorItems=items;window.monitorTotal=large?12345:5;
      window.restoreMaximum=large?10000:3;
      window.restoringCount=large?1234:2;window.availableCount=large?5678:1;
      window.ask=async()=>false;
      window.api=async(path,options={})=>{
        calls.push({path,options});
        return {project_id:null,items:monitorItems,page:1,
          total_pages:Math.max(1,Math.ceil(monitorTotal/5)),total_items:monitorTotal,
          restoring_waves:restoringCount,restore_max_slots:restoreMaximum,available_waves:availableCount,
          ...(with_metadata?{read_model:{availability:'AVAILABLE',computed_at:'2026-12-25T12:00:00Z',
            version:'9007199254740993'}}:{})};
      };
    }""", {'items':[wave(wave_id=109+i,transferred_files=1,
        total_files=9007199254740991 if large_files else 4) for i in range(5)],'large':large,'with_metadata':with_metadata})
    page.add_script_tag(path='app/static/console-panel-reads.js')
    install_freshness(page)
    page.add_style_tag(path='app/static/list-pagination.css')
    page.add_script_tag(path='app/static/list-pagination.js')
    page.add_script_tag(path='app/static/restore-monitor.js')
    if queue_ready:
        page.evaluate("renderTransferQueue({project_id:null,waves:[],continuous_lane:{}})")
    else:
        page.evaluate("raijinStartRestoreMonitor()")
    page.wait_for_function("document.querySelector('.restore-operation')?.getAttribute('aria-busy')==='false'")
    page.wait_for_function("document.querySelector('.monitor-wave-count b')?.textContent!=='—'")
    return page


@pytest.mark.parametrize('initial,target', [('en','pt'),('pt','en')])
@pytest.mark.parametrize('key', ['restoring_waves','available_waves'])
def test_counter_popup_preserves_keyboard_node_and_localizes_help(shell, initial, target, key):
    page=shell
    page.set_viewport_size({'width':390,'height':850})
    page.evaluate('(language)=>setLanguage(language)',initial)
    install_monitor(page)
    counter=page.locator('[data-restore-monitor-counter='+key+']')
    counter.focus()
    popup=page.locator('#raijin-context-tooltip')
    popup.wait_for(state='visible')
    page.evaluate("""key=>{
      window.counterOwner=document.querySelector('[data-restore-monitor-counter="'+key+'"]');
      window.counterReads=calls.length;
    }""",key)
    page.evaluate('(language)=>setLanguage(language)',target)
    assert counter.evaluate('(node)=>node===counterOwner&&node===document.activeElement')
    label_key='counterRestoring' if key=='restoring_waves' else 'counterAvailable'
    label=page.evaluate("key=>t('restoreMonitor.'+key)",label_key)
    help=page.evaluate("key=>t('restoreMonitor.'+key+'Help')",label_key)
    assert label in popup.inner_text() and help in ' '.join(popup.inner_text().split())
    assert label in counter.get_attribute('aria-label')
    assert not counter.get_attribute('title')
    box=popup.bounding_box()
    assert box and box['x']>=0 and box['x']+box['width']<=390
    assert box['y']>=0 and box['y']+box['height']<=850
    assert page.evaluate('calls.length===counterReads')


@pytest.mark.parametrize('initial,target', [('en','pt'),('pt','en')])
def test_large_counter_values_use_locale_and_keep_palette(shell, initial, target):
    page=shell
    page.evaluate('(language)=>setLanguage(language)',initial)
    install_monitor(page,large=True)
    page.evaluate('(language)=>setLanguage(language)',target)
    assert page.locator('.monitor-wave-count b').all_text_contents()==page.evaluate(
        "()=>[fmt(1234)+'/'+fmt(10000),fmt(5678)]")
    assert page.locator('.monitor-wave-count svg').evaluate_all(
        "nodes=>nodes.map(node=>node.getAttribute('color'))")==['#fbbf24','#22d3ee']
    assert page.evaluate('calls.length')==1


@pytest.mark.parametrize('initial,target', [('en','pt'),('pt','en')])
def test_delta_popup_formats_history_and_fits_narrow_viewport(shell, initial, target):
    page=shell
    page.set_viewport_size({'width':390,'height':850})
    page.evaluate('(language)=>setLanguage(language)',initial)
    install_monitor(page,large_files=True)
    page.evaluate("""()=>{
      window.monitorNow=Date.now();Date.now=()=>monitorNow;
    }""")
    values=[123456789012345,234567890123456,345678901234567]
    for delta in values:
        page.evaluate("""delta=>{
          monitorItems[0].transferred_files+=delta;
          raijinRefreshRestoreMonitor();
        }""",delta)
        page.wait_for_function("""delta=>document.querySelector('[data-delta-key="109:transferred_files"]')?.textContent==='+'+fmt(delta)""",arg=delta)
    marker=page.locator('[data-delta-key="109:transferred_files"]')
    marker.focus()
    page.evaluate('(language)=>setLanguage(language)',target)
    marker=page.locator('[data-delta-key="109:transferred_files"]')
    assert marker.evaluate('(node)=>node===document.activeElement')
    popup=page.locator('#queue-delta-tooltip')
    assert popup.is_visible()
    expected=page.evaluate("values=>t('restoreMonitor.updated',{values:values.map(fmt).join(', '),elapsed:'0s'})",list(reversed(values)))
    assert popup.inner_text()==expected
    box=popup.bounding_box()
    assert box and box['x']>=0 and box['x']+box['width']<=390
    assert box['y']>=0 and box['y']+box['height']<=850
    page.evaluate('monitorNow+=23000')
    page.wait_for_function("document.querySelector('#queue-delta-tooltip').textContent.includes('23s')")
    assert expected.split(' (')[0] in marker.get_attribute('aria-label')
    assert page.evaluate('calls.length')==4


@pytest.mark.parametrize('result', ['resolve','reject'])
def test_monitor_counter_copy_is_readable_before_catalog_readiness(shell, result):
    page=install_monitor(shell,pending_catalog=True,with_metadata=True)
    counter=page.locator('[data-restore-monitor-counter=restoring_waves]')
    assert counter.get_attribute('data-popup-text').startswith('Restoring:')
    assert 'freshness.' not in page.locator('[data-restore-monitor-publication]').get_attribute('aria-label')
    page.evaluate('()=>'+('finishMonitorCatalog()' if result=='resolve' else 'failMonitorCatalog()'))
    expected=page.evaluate("t('restoreMonitor.counterRestoring')") if result=='resolve' else 'Restoring'
    assert counter.get_attribute('data-popup-text').startswith(expected+':')
    assert page.evaluate('calls.length')==1


@pytest.mark.parametrize('initial,target',[('en','pt'),('pt','en')])
def test_monitor_publication_popup_keeps_its_keyboard_owner(shell,initial,target):
    page=shell
    page.evaluate('(language)=>setLanguage(language)',initial)
    install_monitor(page,with_metadata=True)
    info=page.locator('[data-restore-monitor-publication]')
    info.focus()
    popup=page.locator('#raijin-context-tooltip');popup.wait_for(state='visible')
    page.evaluate("window.publicationOwner=document.querySelector('[data-restore-monitor-publication]')")
    page.evaluate('(language)=>setLanguage(language)',target)
    assert info.evaluate('(node)=>node===publicationOwner&&node===document.activeElement')
    assert '9007199254740993' in popup.inner_text()
    assert page.evaluate("t('freshness.version',{version:'9007199254740993'})") in popup.inner_text()
    assert page.evaluate('calls.length')==1
