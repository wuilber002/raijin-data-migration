"""Execute the actual console refresh without any server/provider requests."""
from pathlib import Path
import os

import pytest
from test_restore_statistics_browser import browser

pytestmark = pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER') != '1', reason='Opt-in Chromium tests')
ROOT = Path(__file__).resolve().parents[1]


def page_read_assets(page):
    page.add_script_tag(path=ROOT / 'app/static/console-panel-reads.js')
    page.add_script_tag(path=ROOT / 'app/static/list-pagination.js')


@pytest.mark.parametrize('count,heavy', [(0, True), (12, True), (999999, True),
    (1000000, False), (7654322, False), (None, False), ('12', False), (-1, False), (1.5, False)])
def test_refresh_requires_exact_small_inventory_count_not_newly_inserted_count(browser, count, heavy):
    shell = (ROOT / 'app/static/index.html').read_text()
    start = shell.index('async function loadWaves(){')
    page = browser.new_page()
    page.route('**/*', lambda route: route.abort())
    page.set_content('<div id="view-migrations" class="active"></div><div id="waves"></div>')
    page.add_script_tag(content='''
      const $=s=>document.querySelector(s);
      let selectedSource=34,sources=[],waveListRequestController=null;
      let waveRenderedKey='',waveRenderedRows=null;
      window.calls=[];
      const cancelWaveListRead=()=>waveListRequestController?.abort();
      const renderWaveHeads=()=>{};
      const apiReadCache=new Map(),projectScopedPath=x=>x;
      const api=async path=>{window.calls.push(path);return []};
    ''')
    page_read_assets(page)
    page.add_script_tag(content=shell[start:shell.index('\nasync function verifyWave(', start)])
    # Matches the source's rediscovery checkpoint from the incident: zero new
    # objects must not be interpreted as an empty inventory.
    page.evaluate('n=>{sources=[{id:34,inventory_objects:n,discovery_objects_inserted:0,discovery_generation:2}]}', count)
    for _ in range(3):
        page.evaluate('loadWaves()')
    calls = page.evaluate('window.calls')
    assert calls.count('/api/sources/34/waves?automatic_totals=true') == (3 if heavy else 0)
    assert '/api/sources/34/waves' not in calls
    assert '/api/sources/34/waves/heads?limit=10&page=1' in calls
    if not heavy:
        assert calls == ['/api/sources/34/waves/heads?limit=10&page=1'] * 3
    page.close()


def test_stale_small_catalogue_keeps_heads_after_server_declines_automatic_totals(browser):
    shell=(ROOT/'app/static/index.html').read_text()
    page=browser.new_page()
    page.set_content('<section id="view-migrations" class="active"><div id="waves"></div></section>')
    page.evaluate("""()=>{
      window.$=s=>document.querySelector(s);window.selectedSource=24;window.sources=[{id:24,inventory_objects:12}];
      window.apiReadCache=new Map();window.projectScopedPath=p=>p;window.cancelWaveListRead=()=>{};
      window.escape=String;window.duration=String;window.waveActionButtons=()=>'<button>Relatório</button>';
      window.calls=[];window.api=async path=>{
        calls.push(path);
        if(path.includes('/heads?'))return [{id:12,status:'RESTORED',name:'onda',restore_days:1}];
        throw Object.assign(Error('large'),{status:409,code:'WAVE_AUTOMATIC_TOTALS_UNAVAILABLE'});
      };
    }""")
    page_read_assets(page)
    page.add_script_tag(content=shell[shell.index('function renderWaveHeads('):shell.index('async function verifyWave(')])
    page.evaluate('RaijinPanelReads.sourceTimings.start(24)')
    assert page.evaluate('loadWaves()')
    samples=page.evaluate('RaijinPanelReads.sourceTimings.stop().samples')
    assert [(r['panel'],r['outcome']) for r in samples]==[('waves/heads','ok'),('waves','totals_skipped')]
    assert page.evaluate('calls')==['/api/sources/24/waves/heads?limit=10&page=1','/api/sources/24/waves?automatic_totals=true']
    assert 'Totais automáticos indisponíveis' in page.locator('#waves').inner_text()
    assert 'onda' in page.locator('#waves tbody').inner_text()
    page.close()


def test_automatic_wave_refresh_retains_only_matching_heads_and_handles_refusal(browser):
    shell = (ROOT / 'app/static/index.html').read_text()
    page = browser.new_page()
    page.set_content('<section id="view-migrations" class="active"><div id="waves"></div></section>')
    page.evaluate("""()=>{
      window.$=s=>document.querySelector(s);window.selectedSource=24;window.sources=[{id:24,inventory_objects:12}];
      window.apiReadCache=new Map();window.projectScopedPath=p=>p;window.cancelWaveListRead=()=>{};
      window.escape=window.fmt=window.bytes=window.duration=String;window.waveActionButtons=()=>'<button>Relatório</button>';
      window.waveRenderedKey='';window.waveRenderedRows=null;window.waveListRequestController=null;
      window.head={id:7,status:'RESTORED',name:'onda',restore_days:1};
      window.good={...head,objects:10,bytes:100,transferred_objects:3,transferred_bytes:30};
      window.api=async path=>path.includes('/heads?')?[head]:[good];
    }""")
    page_read_assets(page)
    page.add_script_tag(content=shell[shell.index('function renderWaveHeads('):shell.index('async function verifyWave(')])
    page.evaluate('loadWaves()')
    page.evaluate("""()=>{
      $('#waves button').focus();
      api=async path=>path.includes('/heads?')?[head]:new Promise(resolve=>window.finish=resolve);
      window.read=loadWaves().catch(error=>error.retryable);
    }""")
    page.wait_for_function('typeof finish==="function"')
    assert page.locator('#waves button:focus').count() == 1
    assert page.locator('.wave-progress-cell').inner_text() == '30%'
    assert page.evaluate('finish([good,good]);read') is False
    assert page.locator('.wave-progress-cell').inner_text() == '30%'
    # Same cached ETag body can skip work only while the full table is mounted.
    page.evaluate("""()=>{
      window.cached=[good];
      api=async path=>path.includes('/heads?')?[head]:cached;
      return loadWaves();
    }""")
    assert page.evaluate('loadWaves()') is False
    assert page.evaluate("head={...head,status:'PAUSED'};loadWaves()") is True
    assert page.locator('.wave-progress-cell').inner_text() == '30%'
    page.evaluate("""()=>{
      api=async path=>{
        if(path.includes('/heads?'))return [head];
        throw Object.assign(Error('limit'),{status:409,code:'WAVE_AUTOMATIC_TOTALS_UNAVAILABLE'});
      };
      return loadWaves();
    }""")
    assert 'Totais automáticos indisponíveis' in page.locator('#waves').inner_text()
    assert page.locator('.wave-progress-cell').count() == 0
    page.close()


def test_published_wave_totals_cannot_reactivate_stopped_waves(browser):
    shell=(ROOT/'app/static/index.html').read_text()
    page=browser.new_page()
    page.set_content('<section id="view-migrations" class="active"><div id="waves"></div></section>')
    page.evaluate("""()=>{
      window.$=s=>document.querySelector(s);window.selectedSource=24;window.sources=[];
      window.apiReadCache=new Map();window.projectScopedPath=p=>p;window.cancelWaveListRead=()=>{};
      window.escape=window.fmt=window.bytes=window.duration=String;
      window.waveRenderedKey='';window.waveRenderedRows=null;window.waveListRequestController=null;
      window.RaijinWaveReadModes=new Map([['24',true]]);
      window.heads=['RESTORED','RESTORED','RESTORED','RESTORING','RESTORED'].map((status,i)=>({
        id:i+1,status,name:'onda',restore_days:1}));
      window.published=heads.map((head,i)=>({...head,objects:10,bytes:100,transferred_objects:3,
        transferred_bytes:30,status:i===4?'SUPERSEDED':i===3?'RESTORING':'TRANSFERRING',
        can_delete:true,is_transferring:i!==4}));
      window.calls=[];
      window.api=async path=>{calls.push(path);return path.includes('/heads?')?heads:published};
    }""")
    page_read_assets(page)
    page.add_script_tag(content=shell[shell.index('function waveActionButtons('):shell.index('async function verifyWave(')])
    page.evaluate('loadWaves()')
    page.evaluate("""()=>{
      window.originalTotals=$('#waves').waveTotals.values;
      heads=['PAUSED','FAILED','SUPERSEDED','RESTORING','PAUSED'].map((status,i)=>({...heads[i],status}));
      window.api=async path=>{
        calls.push(path);
        if(path.includes('/heads?'))return heads;
        return new Promise(resolve=>{window.finishTotals=()=>resolve(published)});
      };
      window.refresh=loadWaves();
    }""")
    page.wait_for_function('typeof window.finishTotals==="function"')
    assert page.evaluate("Array.from(originalTotals).every(([id,v])=>$('#waves').waveTotals.values.get(id)===v)")
    assert page.evaluate('waveRenderedRows[4].status')=='PAUSED'
    assert page.locator('#waves .tag-transferring').count()==1
    assert page.locator('#waves .wave-remove-action').first.is_disabled()
    assert page.locator('#waves .wave-progress-cell').all_inner_texts()==['30%']*5
    page.evaluate('()=>{finishTotals();return refresh}')
    assert page.evaluate('waveRenderedRows.map(w=>w.status)')==[
        'SUPERSEDED','RESTORING','SUPERSEDED','FAILED','PAUSED']
    assert page.locator('#waves .tag-transferring').count()==1
    assert page.locator('#waves .wave-progress-cell').all_inner_texts()==['30%']*5
    assert page.locator('#waves .wave-resume-action').nth(2).is_disabled()
    assert page.locator('#waves .wave-remove-action').first.is_disabled()
    assert page.evaluate('published[0].status')=='TRANSFERRING'
    assert page.evaluate('calls.length')==4
    page.close()


def test_wave_page_retry_and_context_change_keep_only_owned_rows(browser):
    shell = (ROOT / 'app/static/index.html').read_text()
    page = browser.new_page()
    page.set_content('<section id="view-migrations" class="active"><button id="waves-queue-all"></button><div id="waves"></div></section>')
    page.evaluate("""() => {
      window.$=s=>document.querySelector(s);window.selectedSource=24;window.sources=[{id:24,inventory_objects:2000000}];
      window.waveListRequestController=null;window.waveRenderedKey='';window.waveRenderedRows=null;
      window.cancelWaveListRead=()=>waveListRequestController?.abort();
      window.calls=[];window.fail=true;window.escape=String;window.duration=String;window.waveActionButtons=()=>'';
      window.api=async path=>{
        calls.push(path);
        if(!path.includes('/heads?'))throw Error('unexpected aggregate');
        const after=Number(new URL(path,'http://local').searchParams.get('page'))-1;
        if(after&&fail)throw Error('offline');
        return Array.from({length:after||selectedSource===25?1:10},(_,i)=>({
          id:after||selectedSource===25?1:11-i,total_waves:selectedSource===25?1:11,status:'PLANNED',name:'wave',restore_tier:'bulk',restore_days:1}));
      };
    }""")
    page_read_assets(page)
    page.add_style_tag(path=ROOT / 'app/static/list-pagination.css')
    page.add_script_tag(content=shell[shell.index('function renderWaveHeads('):shell.index('async function verifyWave(')])
    page.evaluate('() => {window.historyReads=[];window.loadPipelineHistory=()=>historyReads.push(selectedSource)}')
    for marker in ('const loadWavesWithPipelineHistory=loadWaves;', 'const loadWavesBase=loadWaves;'):
        start = shell.index(marker)
        page.add_script_tag(content=shell[start:shell.index('return changed;\n};', start)+len('return changed;\n};')])
    page.evaluate('loadWaves()')
    rows = page.locator('#waves tbody tr')
    assert rows.count() == 10 and '#11:' in rows.first.inner_text()
    assert 'outras páginas' in page.locator('#waves-queue-all').get_attribute('title')
    assert rows.nth(9).locator('button').get_attribute('onclick') == 'queuePlannedWave(2)'
    page.add_script_tag(content=next(line for line in shell.splitlines() if line.startswith('function syncSourceDependentControls(')))
    page.evaluate("""()=>{
      for(const id of ['source-validate-destination','source-edit-action','source-discovery-action',
        'wave-creation-empty','wave-creation-controls','wave-create-submit','source-lifecycle-action']){
        const button=document.createElement('button');button.id=id;document.body.append(button);
      }
      sources[0].can_delete=true;syncSourceDependentControls();
    }""")
    assert page.locator('#waves-queue-all').is_enabled()
    assert page.locator('#source-lifecycle-action').inner_text()=='Excluir'
    page.evaluate("sources[0].can_delete=false;syncSourceDependentControls()")
    assert page.locator('#source-lifecycle-action').inner_text()=='Desativar'
    assert page.locator('#waves-queue-all').is_enabled()
    page.evaluate("window.raijinSelectedProjectId=7;syncSourceDependentControls()")
    assert page.locator('#waves-queue-all').is_disabled()
    page.evaluate("window.raijinSelectedProjectId=''")
    next_page = page.get_by_role('button', name='Próxima página', exact=True)
    height = page.locator('#waves').bounding_box()['height']
    assert page.get_by_role('button', name='Primeira página', exact=True).is_disabled()
    page.get_by_role('button', name='Última página', exact=True).click()
    page.get_by_text('Não foi possível carregar a página.', exact=True).wait_for()
    assert rows.count() == 10 and '#11:' in rows.first.inner_text()
    assert page.locator('.raijin-page-number').inner_text() == '1/2'
    page.evaluate('fail=false')
    page.get_by_role('button', name='Tentar novamente', exact=True).click()
    page.wait_for_function("document.querySelector('.raijin-page-number').textContent==='2/2'")
    assert rows.count() == 1 and '#1:' in rows.first.inner_text()
    assert page.locator('#waves').bounding_box()['height'] < height
    assert page.locator('#waves').evaluate('node=>node.scrollHeight<=node.clientHeight')
    assert next_page.is_disabled()
    page.get_by_role('button', name='Página anterior', exact=True).click()
    page.wait_for_function("document.querySelectorAll('#waves tbody tr').length===10")
    page.evaluate('selectedSource=25;loadWaves()')
    assert page.locator('.wave-list-pages .raijin-page-number').inner_text() == '1/1' and rows.count() == 1
    assert page.evaluate('calls.map(path=>path.split("page=")[1])') == ['1','2','2','1','1']
    assert page.evaluate('historyReads') == [24, 25]  # no history refresh on pagination
    page.close()


def test_old_or_incomplete_source_payload_also_uses_lightweight_reads(browser):
    # The type check rejects undefined just like null; keep this contract explicit.
    shell = (ROOT / 'app/static/index.html').read_text()
    assert "!Number.isSafeInteger(inventoryCount)" in shell


def test_wave_refresh_preserves_current_menu_and_focus_without_extra_reads(browser):
    shell = (ROOT / 'app/static/index.html').read_text()
    page = browser.new_page()
    page.set_content('<section id="view-migrations" class="active"><div id="waves" '
                     'style="width:360px;height:140px;overflow:auto"></div></section>'
                     '<style>table{width:980px}tr{height:60px}</style>')
    page.add_script_tag(content="""const $=s=>document.querySelector(s);
      let selectedSource=24,sources=[],waveListRequestController=null,waveRenderedKey='',waveRenderedRows=null;
      let apiReadCache=new Map(),projectScopedPath=x=>x,costEstimationEnabled=true;
      let duration=String,fmt=String,bytes=String,escape=String;
      const cancelWaveListRead=()=>waveListRequestController?.abort();
      window.RaijinWaveReadModes=new Map([['24',true],['25',true]]);
      window.costReads=0;const loadCostTooltip=()=>costReads++;
      const refreshCostTooltip=()=>{};
      window.first=1;
      window.api=async path=>Array.from({length:10},(_,i)=>({id:i+first,status:'RESTORED',
        name:'wave',objects:10,transferred_objects:1,bytes:500,transferred_bytes:50}));
      window.raijinDecorateWaveTable=()=>{addWaveCostButtons();normalizeWaveActions()};
    """)
    page_read_assets(page)
    page.add_script_tag(path='app/static/action-menu.js')
    for start,end in [('function waveActionButtons(', 'async function verifyWave('),
                      ('  window.raijinWavePosition=panel=>', "  const loadWavesWithNormalizedActions")]:
        pos = shell.index(start)
        page.add_script_tag(content=shell[pos:shell.index(end,pos)])
    page.add_script_tag(content='\n'.join(line for line in shell.splitlines() if line.startswith(
        ('async function loadWaveCostTooltip(', 'function addWaveCostButtons('))))
    page.evaluate('loadWaves()')
    row = page.locator('#waves tbody tr').filter(has_text='#6:')
    row.locator('summary').click()
    row.locator('.wave-cost-action').focus()
    assert row.locator('details[open] .wave-cost-action:focus').count()==1
    page.evaluate("()=>{$('#waves').scrollLeft=72;$('#waves').scrollTop=100;first=2}")
    page.evaluate("""async()=>{
      await loadWaves();normalizeWaveActions();normalizeWaveActions();
      await new Promise(resolve=>requestAnimationFrame(()=>requestAnimationFrame(resolve)));
    }""")
    assert row.locator('details[open] .wave-cost-action:focus').count()==1
    assert page.evaluate("[$('#waves').scrollLeft,$('#waves').scrollTop,costReads]")==[72,100,1]
    page.evaluate('selectedSource=25;loadWaves()')
    assert page.locator('#waves details[open],#waves :focus').count()==0
    assert page.evaluate('costReads')==1
    page.close()


def test_wave_refresh_coalesces_notifications_and_fences_source_changes(browser):
    shell = (ROOT / 'app/static/index.html').read_text()
    start = shell.index('  const loadWavesUncoalesced=loadWaves;')
    page = browser.new_page()
    page.set_content('<section id="view-migrations" class="active"></section>')
    page.add_script_tag(content='''
      let selectedSource=1, waveListRequestController=null;
      window.raijinSelectedProjectId=2; const $=s=>document.querySelector(s);
      window.calls=[]; window.resolvers=[];
      let loadWaves=()=>{waveListRequestController=new AbortController();
        calls.push(selectedSource);return new Promise(resolve=>resolvers.push(resolve))};
      document.addEventListener('raijin:source-changed',()=>waveListRequestController?.abort());
    ''')
    page.add_script_tag(content=shell[start:shell.index('</script>',start)])
    page.evaluate('() => { loadWaves();loadWaves();loadWaves(); }')
    assert page.evaluate('calls') == [1]
    page.evaluate('resolvers.shift()(true)')
    page.wait_for_function('calls.length===2')
    page.evaluate('''() => {
      loadWaves(); selectedSource=2;
      document.dispatchEvent(new Event('raijin:source-changed')); loadWaves();
      resolvers.shift()(true);
    }''')
    page.wait_for_timeout(50)
    assert page.evaluate('calls') == [1, 1, 2]
    page.evaluate('resolvers.shift()(true)')
    assert page.evaluate('''async () => {
      const first=loadWaves();
      loadWaves();
      resolvers.shift()(Promise.reject(Object.assign(Error('invalid'),{
        status:503,code:'PROJECTION_PREPARATION_UNAVAILABLE'})));
      return first.catch(error=>error.message);
    }''') == 'invalid'
    assert page.evaluate('calls') == [1, 1, 2, 2]
    # A subsequent independent refresh must still recover.
    page.evaluate('() => { loadWaves(); resolvers.shift()(true); }')
    assert page.evaluate('calls') == [1, 1, 2, 2, 2]
    page.close()
