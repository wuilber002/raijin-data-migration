"""Real restore table with persistent monitoring, controlled local responses."""
from pathlib import Path
import os
import json
import time
import pytest

from console_freshness_browser import install_freshness

from test_restore_statistics_browser import browser, render, wave

pytestmark=pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER')!='1',reason='Opt-in Chromium tests')


def setup(browser,role='OPERATOR',stored=None,initial_transferred=1,clock_time=None):
    page=render(browser)
    if clock_time:
        page.clock.install(time=clock_time)
    catalogs={locale:json.loads(Path(f'app/static/locales/{locale}.json').read_text())
              for locale in ('en-US','pt-BR')}
    page.evaluate(r"""catalogs=>{
      window.monitorLocale='pt-BR';window.raijinLocale=()=>monitorLocale;
      window.t=(key,values={})=>(catalogs[monitorLocale][key]||key).replace(/{{(\w+)}}/g,(_,name)=>values[name]??'');
    }""", catalogs)
    if stored is not None:
        page.evaluate('''stored=>{window.testStorage={...stored};Object.defineProperty(window,'sessionStorage',{
          configurable:true,value:{getItem:key=>testStorage[key]??null,setItem:(key,value)=>{testStorage[key]=String(value)}}})}''',stored)
    page.evaluate('''data=>{
      window.raijinConsoleRole=data.role;window.calls=[];window.confirmed=true;
      window.items=[
        {wave_id:109,status:'RESTORING',wave_name:'active',total_files:4,restored_files:2,transferred_files:data.initial},
        {wave_id:111,status:'RESTORE_SCHEDULED',wave_name:'scheduled',total_files:4},
        {wave_id:112,status:'PAUSED',wave_name:'paused after processing',total_files:4},
        {wave_id:113,status:'FAILED',wave_name:'failed after processing',total_files:4},
        {wave_id:110,status:'COMPLETED',wave_name:'finished',total_files:4,restored_files:4,transferred_files:4,can_dismiss:true}];
      window.ask=async()=>confirmed;
      window.api=async(path,options={})=>{
        calls.push({path,options});
        if(options.method==='POST'){
          if(window.failRemoval)throw new Error('network failed');
          items=items.filter(wave=>wave.wave_id!==110);return {dismissed:true};
        }
        if(window.failRead)throw new Error('network failed');
        const params=new URL('http://local'+path).searchParams;
        const number=Number(params.get('page')),project_id=Number(params.get('project_id'))||null;
        const total=items.length===5?6:items.length;
        const result=number===2&&total>5?{project_id,items:[{wave_id:150,status:'COMPLETED',wave_name:'next page'}],page:2,total_pages:2,total_items:6}
          :{project_id,items:[...items],page:1,total_pages:Math.max(1,Math.ceil(total/5)),total_items:total};
        if(window.deferRead)return new Promise(resolve=>window.finishRead=()=>resolve(result));
        return result;
      };
    }''',{'role':role,'initial':initial_transferred})
    page.add_script_tag(content=Path('app/static/console-panel-reads.js').read_text())
    install_freshness(page)
    page.add_style_tag(path='app/static/list-pagination.css')
    page.add_script_tag(path='app/static/list-pagination.js')
    html=Path('app/static/index.html').read_text()
    start=html.index('async function confirmLocalizedAction(')
    page.add_script_tag(content=html[start:html.index('function openAwsSecretTemplateModal(',start)])
    page.add_script_tag(content=Path('app/static/restore-monitor.js').read_text())
    page.evaluate("renderTransferQueue({project_id:null,waves:[],continuous_lane:{}})")
    page.wait_for_function("Boolean(document.querySelector('.restore-monitor-dismiss'))")
    return page


def test_monitor_relocalizes_page_and_removal_without_read(browser):
    page=setup(browser)
    page.get_by_role('button',name='Próxima página').focus()
    page.evaluate("monitorLocale='en-US';document.dispatchEvent(new Event('raijin:language-changed'))")
    assert page.get_by_role('button',name='Next page').evaluate('node=>node===document.activeElement')
    assert '6 wave(s) being monitored' in page.locator('.restore-operation .queue-panel-heading').inner_text()
    remove=page.get_by_role('button',name='Remove wave #110 from this list only')
    assert 'history are retained' in remove.get_attribute('data-help')
    page.evaluate("window.ask=async message=>{window.confirmationCopy=message;return false}")
    remove.click()
    assert 'No transfers or restores will change' in page.evaluate('confirmationCopy')
    assert page.evaluate('calls.length')==1


def test_monitor_localizes_row_and_column_tooltips_without_read(browser):
    page=setup(browser)
    install_popup(page)
    page.add_style_tag(path='app/static/button-tooltips.css')
    page.add_script_tag(path='app/static/button-tooltips.js')
    page.evaluate("""()=>{
      renderTransferQueue({project_id:null,continuous_lane:{},waves:[
        {wave_id:109,status:'RESTORING',restore:{requested_at:'2026-12-05T00:00:00Z'},
         project_name:'Example <Project>',state_history:[{state:'RESTORING',current:true,duration_seconds:60}]}
      ]});
    }""")
    row=page.locator('.restore-operation tbody tr').filter(has_text='#109')
    popup=page.locator('.raijin-tooltip:visible')
    clock=row.locator('[data-restore-clock]')
    state=row.locator('.state-history-trigger')
    link=row.locator('.queue-wave-link')
    page.wait_for_function("calls.length>=2 && !document.querySelector('.restore-operation[aria-busy=true]')")
    calls=page.evaluate('calls.length')
    for locale,project,elapsed,requested,history,current,files,failure in (
        ('pt-BR','Projeto','Decorrido','Restore solicitado','Histórico da wave','Estado atual',
         'Arquivos: 4','Arquivos atualmente no estado FAILED'),
        ('en-US','Project','Elapsed','Restore requested','Wave history','Current state',
         'Files: 4','Files currently in the FAILED state'),
        ('pt-BR','Projeto','Decorrido','Restore solicitado','Histórico da wave','Estado atual',
         'Arquivos: 4','Arquivos atualmente no estado FAILED'),
    ):
        page.evaluate("locale=>{monitorLocale=locale;document.dispatchEvent(new Event('raijin:language-changed'))}",locale)
        link.hover()
        assert page.locator('.raijin-button-tooltip-title:visible').inner_text() == f'{project}: Example <Project>'
        page.mouse.move(0,0)
        assert clock.inner_text().startswith(elapsed)
        clock.focus()
        assert requested in popup.inner_text()
        state.hover()
        assert history in popup.inner_text() and current in popup.inner_text()
        header=page.get_by_role('columnheader',name='Failure',exact=True)
        page.mouse.move(0,0)
        header.focus()
        assert failure in popup.inner_text()
        assert not any(node.get_attribute('title') for node in (link,clock,state,header))
        assert row.locator('[aria-label]').evaluate_all('nodes=>nodes.map(node=>node.getAttribute("aria-label"))').count(files)>=1
    assert page.evaluate('calls.length')==calls
    page.close()


def test_monitor_global_wave_counts(browser):
    page=setup(browser)
    install_popup(page)
    counts=page.locator('.monitor-wave-count b')
    assert counts.all_text_contents()==['—','—']
    page.evaluate("""()=>{
      const api=window.api;
      window.api=async(...args)=>({...await api(...args),restoring_waves:3,restore_max_slots:3,available_waves:0});
      window.raijinRefreshRestoreMonitor();
    }""")
    page.wait_for_function("document.querySelector('.monitor-wave-count b')?.textContent==='3/3'")
    assert counts.all_text_contents()==['3/3','0']
    counters=page.locator('.monitor-wave-count')
    assert counters.all_text_contents()==['3/3','0']
    for i,(label,color) in enumerate([('Em restore','#fbbf24'),('Disponíveis','#22d3ee')]):
        item=counters.nth(i)
        assert not item.get_attribute('title')
        item.locator('svg').hover()
        popup=page.locator('.raijin-tooltip:visible')
        assert label in popup.inner_text()
        assert popup.bounding_box()['width']<=352
        page.mouse.move(0,0)
        item.focus()
        assert label in popup.inner_text()
        page.keyboard.press('Escape')
        assert popup.count()==0
        assert label in item.get_attribute('aria-label')
        assert item.locator('svg').get_attribute('color')==color
        assert item.locator('svg path').evaluate('p=>getComputedStyle(p).fill')=='none'
        assert counts.nth(i).evaluate('b=>getComputedStyle(b).backgroundColor')=='rgba(0, 0, 0, 0)'
        assert item.bounding_box()['y']==counters.first.bounding_box()['y']
    page.evaluate("""()=>{
      const api=window.api;
      window.api=async(...args)=>({...await api(...args),restoring_waves:0,restore_max_slots:4});
      window.raijinRefreshRestoreMonitor();
    }""")
    page.wait_for_function("document.querySelector('.monitor-wave-count b')?.textContent==='0/4'")
    page.close()


def test_monitor_remains_global_when_migration_project_changes(browser):
    page=setup(browser)
    page.evaluate('''()=>{
      window.raijinSelectedProjectId='42';
      document.dispatchEvent(new CustomEvent('raijin:project-changed',{detail:{projectId:'42'}}));
      renderTransferQueue({project_id:null,waves:[],continuous_lane:{}});
    }''')
    page.wait_for_function("calls.filter(c=>c.path.startsWith('/api/restore-monitor')).length>=2")
    assert '#109' in page.locator('.restore-operation').inner_text()
    paths=page.evaluate("calls.filter(c=>c.path.startsWith('/api/restore-monitor')).map(c=>c.path)")
    assert all('project_id=' not in path for path in paths)
    assert page.evaluate('raijinSelectedProjectId') == '42'


def test_monitor_refresh_preserves_keyboard_focus_and_table_scroll(browser):
    page=setup(browser)
    page.add_style_tag(content='.queue-table-wrap{max-width:320px;overflow:auto}.queue-table-wrap table{min-width:900px}')
    page.get_by_role('button',name='Remover wave #110 somente desta lista',exact=True).focus()
    page.evaluate("""()=>{
      document.querySelector('.restore-operation .queue-table-wrap').scrollLeft=150;
      items[0].transferred_files=3;
      renderTransferQueue({project_id:null,waves:[],continuous_lane:{}});
    }""")
    page.wait_for_function("document.querySelector('.queue-file-delta')?.textContent==='+2'")
    assert page.evaluate("document.activeElement?.dataset.restoreMonitorDismiss")=='110'
    assert page.locator('.restore-operation .queue-table-wrap').first.evaluate('(node)=>node.scrollLeft')==150
    page.close()


def install_queue_reader(page):
    shell = Path('app/static/index.html').read_text()
    reader = shell[shell.index('const transferQueuePanelReader='):shell.index('async function loadCoreHealth(')]
    page.evaluate('''()=>{
        document.body.insertAdjacentHTML('beforeend','<div id="view-queue" class="active"></div>');
        window.apiReadCache=new Map();window.loadFlightBoardAvailability=()=>{};
        window.queueCalls=0;window.monitorCalls=0;
        const original=window.api;
        window.api=(path,options)=>{
          if(path==='/api/transfer-queue'){
            queueCalls++;
            return Promise.resolve({project_id:null,waves:[],continuous_lane:{}});
          }
          monitorCalls++;return original(path,options);
        };
    }''')
    page.add_script_tag(content=reader)
    page.add_script_tag(content=Path('app/static/console-publication-refresh.js').read_text())


def test_pending_timeline_does_not_hold_queue_reader(browser):
    page=setup(browser)
    install_queue_reader(page)
    page.evaluate('''()=>{
        window.loadFlightBoardAvailability=()=>new Promise(()=>{});
        window.completedReads=0;
        loadTransferQueuePanel().then(()=>completedReads++);
    }''')
    page.wait_for_function('completedReads===1', timeout=4000)
    page.evaluate('()=>{loadTransferQueuePanel().then(()=>completedReads++)}')
    page.wait_for_function('completedReads===2', timeout=4000)
    assert page.evaluate('queueCalls')==2
    page.close()


def test_identical_queue_refresh_recovers_monitor_without_duplicate_reads(browser):
    page=setup(browser)
    install_queue_reader(page)
    page.evaluate('failRead=true;loadTransferQueuePanel()')
    page.get_by_role('alert').wait_for()
    assert page.evaluate('monitorCalls') == 1
    page.evaluate('failRead=false;items[0].transferred_files=3;loadTransferQueuePanel()')
    page.wait_for_function("document.querySelector('.queue-file-delta')?.textContent==='+2'", timeout=4000)
    assert page.evaluate('[queueCalls,monitorCalls]') == [2,2]
    assert not page.get_by_role('alert').count()
    page.close()


@pytest.mark.parametrize('lane_failure',[True,False])
def test_monitor_publication_survives_simultaneous_failed_lane_refresh(browser,lane_failure):
    page=setup(browser)
    install_queue_reader(page)
    page.evaluate("""failed=>{
      const original=window.api;
      window.api=(path,options)=>path==='/api/transfer-queue'
        ?(failed?Promise.reject(Error('lane unavailable')):new Promise(()=>{})):original(path,options);
      items[0].transferred_files=3;
    }""",lane_failure)
    page.evaluate("""()=>{void RaijinPublicationRefresh.refresh(
      ['transfer-queue','restore-monitor'].map(family=>({
        kind:'CONSOLE_PROJECTION_PUBLISHED',family,migration_project_id:null
      })),{view:'queue',projectId:42})}""")
    page.wait_for_function("document.querySelector('.queue-file-delta')?.textContent==='+2'",timeout=4000)
    assert page.evaluate('monitorCalls')==1
    if lane_failure:
        assert page.locator('[data-panel-read-error]').count()==1
    page.close()


def test_monitor_publications_coalesce_after_pending_page_without_rereading_lane(browser):
    page=setup(browser)
    install_queue_reader(page)
    page.evaluate('''()=>{
      window.publish=(view='queue',project=null)=>RaijinPublicationRefresh.refresh([{
        kind:'CONSOLE_PROJECTION_PUBLISHED',family:'restore-monitor',migration_project_id:project
      }],{view,projectId:42});
      window.deferRead=true;
    }''')
    assert page.evaluate("publish('migrations')")==0
    assert page.evaluate("publish('queue',42)")==0
    page.evaluate('void publish()')
    page.wait_for_function('Boolean(window.finishRead)',timeout=4000)
    page.evaluate('''()=>{
      for(let i=0;i<20;i++)void publish();
      items[0]={...items[0],transferred_files:4};
    }''')
    assert page.evaluate('[queueCalls,monitorCalls]')==[0,1]
    page.evaluate('deferRead=false;finishRead()')
    page.wait_for_function("document.querySelector('.queue-file-delta')?.textContent==='+3'",timeout=4000)
    assert page.evaluate('[queueCalls,monitorCalls]')==[0,2]
    assert not page.evaluate("RaijinPublicationRefresh.published('transfer-queue')")
    page.close()


def test_file_increases_compare_only_successive_valid_page_reads(browser):
    page=setup(browser)
    row=page.locator('.restore-operation tbody tr').filter(has_text='#109')
    assert row.locator('.queue-file-delta').count()==0
    page.evaluate('''()=>{
      items[0]={...items[0],total_files:16,restored_files:3,transferred_files:13,failed_files:1};
      renderTransferQueue({project_id:null,waves:[],continuous_lane:{}});
    }''')
    page.wait_for_function("document.querySelector('.restore-operation tbody tr .queue-file-delta')?.textContent==='+12'")
    cells=row.locator('td')
    assert [cells.nth(i).locator('.queue-file-delta').all_text_contents() for i in range(3,7)]==[['+12'],['+1'],['+12'],[]]
    assert cells.nth(5).locator('.queue-metric-line').nth(1).locator('.queue-file-delta').count()==0
    assert 'Atualizado há' in cells.nth(5).locator('.queue-file-delta').get_attribute('aria-label')
    page.evaluate("renderTransferQueue({project_id:null,waves:[],continuous_lane:{}})")
    page.wait_for_function("document.querySelector('.restore-operation .queue-file-delta')?.textContent==='+12'")
    page.evaluate('''()=>{
      items[0]={...items[0],total_files:15,restored_files:2,transferred_files:12};
      renderTransferQueue({project_id:null,waves:[],continuous_lane:{}});
    }''')
    page.wait_for_function("[...document.querySelectorAll('.restore-operation tbody tr')].some(r=>r.textContent.includes('#109')&&r.textContent.includes('15'))")
    assert row.locator('.queue-file-delta').count()==3
    page.get_by_role('button',name='Próxima página',exact=True).click()
    page.wait_for_function("document.querySelector('.restore-operation .queue-wave-link')?.textContent==='#150'")
    page.get_by_role('button',name='Página anterior',exact=True).click()
    page.wait_for_function("document.querySelector('.restore-operation .queue-wave-link')?.textContent==='#109'")
    assert row.locator('.queue-file-delta').count()==3
    page.close()


def install_popup(page):
    html=Path('app/static/index.html').read_text()
    page.add_script_tag(content=next(line for line in html.splitlines() if line.startswith('(()=>{const tooltip=document.createElement(')))


def test_expiry_clock_distinguishes_untimed_pending_and_delivered(browser):
    page=setup(browser)
    install_popup(page)
    page.evaluate("""()=>{
      for(const [i,count,untimed] of [[0,1,1],[1,1,0],[2,0,0]]){
        items[i].expiry_clock={has_restore:true,expires_at:null};
        items[i].expiry_window={pending_files:count,untimed_files:untimed};
      }
      window.raijinRefreshRestoreMonitor();
    }""")
    icons=page.locator('.wave-expiry-icon')
    assert icons.count()==2
    page.add_style_tag(path='app/static/wave-health.css')
    page.add_script_tag(path='app/static/wave-health.js')
    page.evaluate("""()=>RaijinWaveHealth.receive({at:new Date().toISOString(),
      incidents:[],waves:{109:{severity:'danger',task:'POLL_RESTORE'}}})""")
    assert icons.first.evaluate("""clock=>{
      const alert=clock.previousElementSibling, link=alert.previousElementSibling;
      const rect=n=>n.getBoundingClientRect(), middle=n=>rect(n).top+rect(n).height/2;
      return alert.matches('.wave-health-icon') && link.matches('.queue-wave-link') &&
        rect(link).right<=rect(alert).left && rect(alert).right<=rect(clock).left &&
        Math.abs(middle(link)-middle(clock))<1 && Math.abs(middle(link)-middle(alert))<1;
    }""")
    icons.first.focus()
    popup=page.locator('.raijin-tooltip:visible')
    assert 'sem expiração temporária' in popup.inner_text()
    page.evaluate("monitorLocale='en-US';document.dispatchEvent(new Event('raijin:language-changed'))")
    assert 'no temporary expiration' in popup.inner_text()
    icons.last.focus()
    assert 'not confirmed' in popup.inner_text()
    page.close()


def test_restore_expiry_clock_thresholds_and_live_popup(browser):
    page=setup(browser,clock_time='2026-12-25T12:00:00Z')
    install_popup(page)
    page.clock.pause_at('2026-12-25T12:00:10Z')
    page.evaluate("""()=>{
      document.body.insertAdjacentHTML('beforeend','<div id="view-queue" class="active"></div>');
      const at=hours=>new Date(Date.now()+hours*3600000).toISOString();
      items[0].expiry_clock={has_restore:true,expires_at:at(4)};
      items[1].expiry_clock={has_restore:false,expires_at:null};
      items[2].expiry_clock={has_restore:true,expires_at:at(8)};
      items[3].expiry_clock={has_restore:true,expires_at:at(12)};
      items[4].expiry_clock={has_restore:true,expires_at:null};
      window.raijinRefreshRestoreMonitor();
    }""")
    icons=page.locator('.wave-expiry-icon')
    assert icons.count()==4
    assert icons.evaluate_all('nodes=>nodes.map(n=>n.dataset.expiryLevel)')==[
        'warning','caution','safe','unknown']
    assert icons.evaluate_all('nodes=>nodes.map(n=>getComputedStyle(n).color)')==[
        'rgb(250, 204, 21)','rgb(251, 146, 60)','rgb(74, 222, 128)','rgb(148, 163, 184)']
    clock=page.locator('[data-expiry-wave="109"]')
    assert clock.get_attribute('title') is None
    clock.focus()
    popup=page.locator('.raijin-tooltip:visible')
    assert 'Primeira expiração:' in popup.inner_text()
    start=popup.inner_text()
    assert len(start.splitlines()) == 1 and '2026' not in start
    page.clock.run_for(2100)
    assert popup.inner_text()!=start
    assert icons.evaluate_all('nodes=>nodes.map(n=>n.dataset.expiryLevel)')==[
        'critical','warning','caution','unknown']
    assert clock.evaluate('node=>getComputedStyle(node).color')=='rgb(248, 113, 113)'
    page.evaluate("monitorLocale='en-US';document.dispatchEvent(new Event('raijin:language-changed'))")
    assert 'First expiration:' in popup.inner_text()
    assert len(popup.inner_text().splitlines()) == 1 and '2026' not in popup.inner_text()
    assert clock.evaluate('el=>el===document.activeElement')
    page.clock.fast_forward(4*3600000)
    assert 'deadline reached' in popup.inner_text()
    assert clock.get_attribute('data-expiry-level') == 'expired'
    assert clock.evaluate('el=>getComputedStyle(el).animationName') == 'wave-expiry-pulse'
    assert clock.evaluate('el=>getComputedStyle(el).animationIterationCount') == 'infinite'
    page.keyboard.press('Escape')
    assert popup.count()==0
    clock.hover()
    assert 'deadline reached' in popup.inner_text()
    page.emulate_media(reduced_motion='reduce')
    assert clock.evaluate('el=>getComputedStyle(el).animationName') == 'wave-expiry-pulse'
    assert clock.evaluate('el=>getComputedStyle(el).animationIterationCount') == 'infinite'
    assert clock.evaluate("""el=>{
      const pulse=el.getAnimations()[0], duration=pulse.effect.getTiming().duration;
      pulse.pause();
      const opacityAt=t=>{pulse.currentTime=t;return Number(getComputedStyle(el).opacity)};
      return [opacityAt(0),opacityAt(duration/2),opacityAt(duration)];
    }""") == pytest.approx([1,.65,1])
    page.emulate_media(reduced_motion='no-preference')
    page.evaluate("""()=>{
      items[0].expiry_clock.expires_at=new Date(Date.now()+3600000).toISOString();
      window.raijinRefreshRestoreMonitor();
    }""")
    assert clock.get_attribute('data-expiry-level') == 'critical'
    assert clock.evaluate('el=>getComputedStyle(el).animationName') == 'none'
    page.close()


def test_legacy_popup_uses_raijin_and_wraps_near_viewport_edge(browser):
    page=render(browser,width=320)
    install_popup(page)
    page.evaluate("""()=>{
      const node=document.createElement('span');
      node.id='old-hint';
      node.style='position:fixed;right:0;bottom:0';
      node.title='<img src=x>'+ 'a'.repeat(90);
      node.textContent='i';
      document.body.append(node);
    }""")
    node=page.locator('#old-hint')
    node.hover()
    assert not node.get_attribute('title')
    popup=page.locator('.raijin-tooltip:visible')
    assert popup.inner_text().startswith('<img src=x>') and popup.locator('img').count()==0
    box=popup.bounding_box()
    assert box['x']>=11 and box['x']+box['width']<=309
    assert box['y']+box['height']<node.bounding_box()['y']
    page.close()


def test_wave_tiers_are_distinct_and_match_the_wave(browser):
    page=setup(browser)
    install_popup(page)
    page.evaluate("""()=>{
      items[0].storage_classes=['STANDARD','GLACIER','DEEP_ARCHIVE','INTELLIGENT_TIERING','STANDARD_IA','ONEZONE_IA','STANDARD'];
      items[0].tier_totals={STANDARD:{objects:2,bytes:0},GLACIER:{objects:1,bytes:null}};
      renderTransferQueue({project_id:null,waves:[],continuous_lane:{}});
    }""")
    icons=page.locator('.restore-operation .wave-tier-icons svg')
    icons.nth(5).wait_for()
    assert icons.count()==6
    assert icons.first.get_attribute('aria-label')=='S3 STANDARD'
    icons.first.hover()
    popup=page.locator('.raijin-tooltip:visible')
    assert 'Arquivos: 2' in popup.inner_text()
    assert popup.bounding_box()['width']<200
    assert 'Arquivos: 2' in icons.first.get_attribute('data-rich-help')
    assert 'Tamanho: 0' in icons.first.get_attribute('data-rich-help')
    assert icons.nth(1).get_attribute('data-rich-help')=='S3 GLACIER<br>Arquivos: 1'
    assert icons.nth(2).get_attribute('data-rich-help')=='S3 DEEP_ARCHIVE'
    assert icons.nth(3).bounding_box()['x']>icons.first.bounding_box()['x']
    row=icons.first.locator('xpath=ancestor::tr')
    divider=row.locator('td').nth(2).bounding_box()['x']
    metric=row.locator('.queue-metric-icon').first.bounding_box()['x']
    right=icons.nth(3).bounding_box()
    assert abs((divider-right['x']-right['width'])-(metric-divider)) <= 1
    assert icons.first.bounding_box()['x']>page.locator('.restore-operation .queue-state').first.bounding_box()['x']
    page.close()


def test_tier_icon_options_and_safe_labels(browser):
    page=browser.new_page()
    page.add_script_tag(path='app/static/s3-tier-icon.js')
    page.evaluate("""()=>{
      const host=document.body.appendChild(document.createElement('div'));
      host.id='tier-examples';
      const {render}=RaijinS3TierIcon, totals={objects:1234,bytes:0};
      host.innerHTML=render('STANDARD',totals,{size:24})+
        render('STANDARD',totals,{tooltip:'name'})+
        render('GLACIER',{bytes:null,objects:-1})+
        render('bad" name',totals,{formatSize:()=>'<img src=x>'});
    }""")
    icons=page.locator('#tier-examples svg')
    assert icons.first.bounding_box()['width']==24
    assert icons.first.get_attribute('data-rich-help')=='S3 STANDARD<br>Tamanho: 0 B<br>Arquivos: 1.234'
    assert icons.nth(1).get_attribute('data-rich-help')=='S3 STANDARD'
    assert icons.nth(2).get_attribute('data-rich-help')=='S3 GLACIER'
    assert icons.last.get_attribute('aria-label')=='S3 UNKNOWN'
    assert '<img' not in icons.last.get_attribute('data-rich-help')
    page.evaluate("""()=>{
      window.raijinLocale=()=> 'en-US';
      document.body.innerHTML=RaijinS3TierIcon.render('GLACIER',{bytes:1.5*1024**4,objects:1234});
    }""")
    icon=page.locator('svg')
    assert icon.bounding_box()['width']==16
    assert icon.get_attribute('data-rich-help')=='S3 GLACIER<br>Size: 1.5 TB<br>Files: 1,234'
    page.close()


def test_storage_class_picker_preserves_values(browser):
    page=setup(browser)
    page.evaluate("""()=>{
      const select=document.createElement('select');
      select.id='test-tier';
      select.innerHTML='<option value="">Todas</option><option value="GLACIER">GLACIER (2 GB)</option>';
      document.body.prepend(select);
      raijinTierOptions(select);
    }""")
    picker=page.locator('#test-tier')
    picker.select_option('GLACIER')
    assert picker.input_value()=='GLACIER'
    if page.evaluate("CSS.supports('appearance','base-select') && 'HTMLSelectedContentElement' in window"):
        assert picker.locator('selectedcontent svg').get_attribute('data-rich-help')=='S3 GLACIER'
        assert not picker.get_attribute('title')
        assert not picker.locator('option[title]').count()
        assert picker.get_attribute('data-popup-text')=='S3 GLACIER'
        assert '2 GB' in picker.locator('selectedcontent').text_content()
    picker.select_option('')
    assert picker.input_value()==''
    page.close()


def test_failure_count_colors(browser):
    page=setup(browser)
    cell=page.locator('.restore-operation tbody tr').filter(has_text='#109').locator('td').nth(6)
    for count,color in [(1,'250, 204, 21'),(2,'251, 146, 60'),(5,'251, 146, 60'),(6,'248, 113, 113')]:
        page.evaluate('''n=>{items[0].failed_files=n;
          renderTransferQueue({project_id:null,waves:[],continuous_lane:{}})}''',count)
        page.wait_for_function("""n=>document.querySelector('.restore-operation tbody tr td:nth-child(7) .queue-count-value')?.firstChild.textContent===String(n)""",arg=count)
        assert cell.locator('.queue-count-value').evaluate('el=>getComputedStyle(el).color')==f'rgb({color})'
    page.close()


def test_delta_age_colors_and_tooltip_advance_without_moving_columns(browser):
    page=setup(browser,initial_transferred=100)
    page.evaluate('''()=>{window.fakeNow=Date.now();Date.now=()=>fakeNow;
      items[0].transferred_files=100;renderTransferQueue({project_id:null,waves:[],continuous_lane:{}})}''')
    row=page.locator('.restore-operation tbody tr').filter(has_text='#109')
    page.wait_for_function("[...document.querySelectorAll('.restore-operation tbody tr')].some(r=>r.textContent.includes('#109')&&r.textContent.includes('100'))")
    before=row.locator('td').evaluate_all("cells=>cells.map(cell=>cell.getBoundingClientRect().x)")
    value_before=row.locator('td').nth(5).locator('.queue-count-value').bounding_box()['x']
    page.evaluate('''()=>{items[0].transferred_files=101;
      renderTransferQueue({project_id:null,waves:[],continuous_lane:{}})}''')
    marker=row.locator('td').nth(5).locator('.queue-file-delta')
    marker.wait_for(state='visible')
    assert marker.inner_text()=='+1'
    assert row.locator('td').evaluate_all("cells=>cells.map(cell=>cell.getBoundingClientRect().x)")==before
    assert row.locator('td').nth(5).locator('.queue-count-value').bounding_box()['x']==value_before
    assert marker.bounding_box()['x']+marker.bounding_box()['width'] < row.locator('td').nth(6).locator('.queue-count-value').bounding_box()['x']
    marker.hover()
    assert page.locator('#queue-delta-tooltip').inner_text()=='1 (Atualizado há 0s)'
    page.evaluate('fakeNow+=23000')
    page.wait_for_function("document.querySelector('#queue-delta-tooltip').textContent==='1 (Atualizado há 23s)'")
    page.evaluate('''()=>{renderTransferQueue({project_id:null,waves:[],continuous_lane:{}})}''')
    page.wait_for_function("document.querySelector('.restore-operation .queue-file-delta')?.textContent==='+1'")
    assert page.locator('#queue-delta-tooltip').is_visible()
    assert page.locator('#queue-delta-tooltip').inner_text()=='1 (Atualizado há 23s)'
    for seconds,color in [(119,'74, 222, 128'),(120,'251, 146, 60'),(143,'251, 146, 60'),
                          (300,'251, 146, 60'),(301,'192, 132, 252'),(599,'192, 132, 252')]:
        marker.evaluate("""(node,s)=>{
          fakeNow=Number(node.dataset.deltaAt)+s*1000;
          document.dispatchEvent(new Event('visibilitychange'));
        }""",seconds)
        assert marker.evaluate('node=>getComputedStyle(node).color')==f'rgb({color})'
        if seconds==143:
            assert page.locator('#queue-delta-tooltip').inner_text()=='1 (Atualizado há 2m 23s)'
    page.evaluate('fakeNow+=1000')
    page.wait_for_function("!document.querySelector('.restore-operation .queue-file-delta')")
    page.close()


def test_delta_survives_navigation_and_stale_snapshot_without_fabricating_increase(browser):
    page=setup(browser)
    page.evaluate('''()=>{items[0].transferred_files=13;
      renderTransferQueue({project_id:null,waves:[],continuous_lane:{}})}''')
    page.wait_for_function("document.querySelector('.restore-operation .queue-file-delta')?.textContent==='+12'")
    page.get_by_role('button',name='Próxima página',exact=True).click()
    page.wait_for_function("document.querySelector('.restore-operation .queue-wave-link')?.textContent==='#150'")
    page.get_by_role('button',name='Página anterior',exact=True).click()
    page.wait_for_function("document.querySelector('.restore-operation .queue-file-delta')?.textContent==='+12'")
    page.evaluate('''()=>{const original=window.api;window.api=async(...args)=>{const data=await original(...args);
      if(!args[1]?.method)data.read_model={availability:'STALE',computed_at:new Date().toISOString()};return data};
      renderTransferQueue({project_id:null,waves:[],continuous_lane:{}})}''')
    page.wait_for_function("document.querySelector('.restore-monitor-publication.warning')?.textContent.includes('Dados desatualizados')")
    assert page.locator('.restore-operation .queue-file-delta').inner_text()=='+12'
    page.close()


def test_new_increase_restarts_the_ten_minute_window(browser):
    page=setup(browser)
    page.evaluate('''()=>{window.fakeNow=Date.now();Date.now=()=>fakeNow;
      items[0].transferred_files=13;renderTransferQueue({project_id:null,waves:[],continuous_lane:{}})}''')
    page.wait_for_function("document.querySelector('.restore-operation .queue-file-delta')?.textContent==='+12'")
    page.evaluate('''()=>{fakeNow+=9*60*1000;items[0].transferred_files=16;
      renderTransferQueue({project_id:null,waves:[],continuous_lane:{}})}''')
    page.wait_for_function("document.querySelector('.restore-operation .queue-file-delta')?.textContent==='+3'")
    page.evaluate('fakeNow+=60*1000')
    page.wait_for_timeout(1100)
    assert page.locator('.restore-operation .queue-file-delta').inner_text()=='+3'
    page.evaluate('fakeNow+=9*60*1000')
    page.wait_for_function("!document.querySelector('.restore-operation .queue-file-delta')")
    page.close()


def test_last_three_increases_survive_reload_in_latest_first_order(browser):
    page=setup(browser,stored={})
    for amount in [2,4,7,12]:
        page.evaluate("""n=>{items[0].transferred_files+=n;
            renderTransferQueue({project_id:null,waves:[],continuous_lane:{}})}""",amount)
        page.wait_for_function("n=>document.querySelector('.queue-file-delta')?.textContent==='+'+n",arg=amount)
    storage=page.evaluate('testStorage')
    page.close()
    page=setup(browser,stored=storage,initial_transferred=26)
    page.locator('.queue-file-delta').focus()
    assert page.locator('#queue-delta-tooltip').inner_text().startswith('12, 7, 4 (Atualizado há ')
    page.close()


def test_delta_is_restored_on_reload_without_fabricating_a_new_increase(browser):
    page=setup(browser,stored={})
    page.evaluate('''()=>{items[0].transferred_files=13;
      renderTransferQueue({project_id:null,waves:[],continuous_lane:{}})}''')
    page.wait_for_function("document.querySelector('.restore-operation .queue-file-delta')?.textContent==='+12'")
    storage=page.evaluate('testStorage')
    page.close()
    page=setup(browser,stored=storage,initial_transferred=13)
    page.wait_for_function("document.querySelector('.restore-operation .queue-file-delta')?.textContent==='+12'")
    assert page.locator('.restore-operation .queue-file-delta').count()==1
    page.close()


def test_expired_delta_is_not_restored(browser):
    stored={'raijin-wave-file-deltas-v1':json.dumps([[109,{'transferred_files':{'value':12,'at':int(time.time()*1000)-901000}}]])}
    page=setup(browser,stored=stored,initial_transferred=13)
    assert page.locator('.restore-operation .queue-file-delta').count()==0
    page.close()


@pytest.mark.parametrize('width',[700,390])
def test_delta_keeps_column_positions_on_narrow_screens(browser,width):
    page=setup(browser)
    page.set_viewport_size({'width':width,'height':850})
    row=page.locator('.restore-operation tbody tr').filter(has_text='#109')
    before=row.locator('td').evaluate_all("cells=>cells.map(cell=>cell.getBoundingClientRect().x)")
    page.evaluate('''()=>{items[0].transferred_files=13;
      renderTransferQueue({project_id:null,waves:[],continuous_lane:{}})}''')
    marker=row.locator('td').nth(5).locator('.queue-file-delta')
    marker.wait_for(state='attached')
    assert row.locator('td').evaluate_all("cells=>cells.map(cell=>cell.getBoundingClientRect().x)")==before
    assert marker.bounding_box()['x']+marker.bounding_box()['width'] < row.locator('td').nth(6).locator('.queue-count-value').bounding_box()['x']
    assert page.evaluate('document.documentElement.scrollWidth<=innerWidth')
    page.close()


def test_stale_snapshot_clears_file_delta_and_needs_new_baseline(browser):
    page=setup(browser)
    page.evaluate('''()=>{
      const original=window.api;
      window.api=async(...args)=>{const data=await original(...args);if(!args[1]?.method)data.read_model={availability:window.freshness||'AVAILABLE',computed_at:new Date().toISOString()};return data};
      items[0]={...items[0],transferred_files:13};window.freshness='STALE';
      renderTransferQueue({project_id:null,waves:[],continuous_lane:{}});
    }''')
    page.wait_for_function("document.querySelector('.restore-monitor-publication.warning')?.textContent.includes('Dados desatualizados')")
    assert page.locator('.restore-operation .queue-file-delta').count()==0
    page.evaluate("freshness='AVAILABLE';items[0].transferred_files=20;renderTransferQueue({project_id:null,waves:[],continuous_lane:{}})")
    page.wait_for_function("document.querySelector('.restore-monitor-publication.help')?.dataset.popupText.includes('Consolidado em')")
    assert page.locator('.restore-operation .queue-file-delta').count()==0
    page.close()


def test_transfer_clock_is_stable_and_never_falls_back_to_live_object(browser):
    page=setup(browser)
    page.evaluate('''()=>{
      // Compare refreshes at the same instant, even on slow CI hosts.
      Date.now=()=>Date.parse('2026-12-15T02:03:04Z');
      items[0]={...items[0],status:'TRANSFER_DRAINING',operational_state_since:'2026-12-14T00:00:00Z'};
      window.queueWave={wave_id:109,status:'TRANSFER_DRAINING',operational_state:'TRANSFER DRAINING',
        operational_state_since:new Date().toISOString(),operational_state_elapsed_seconds:17};
      renderTransferQueue({project_id:null,waves:[queueWave],continuous_lane:{}});
    }''')
    page.wait_for_function("[...document.querySelectorAll('.restore-operation tbody tr')].some(r=>r.textContent.includes('#109')&&r.textContent.includes('TRANSFER'))")
    row=page.locator('.restore-operation tr').filter(has_text='#109')
    first=row.inner_text()
    assert row.locator('[data-restore-clock]').get_attribute('data-clock-at')=='2026-12-14T00:00:00Z'
    assert 'Decorrido:' in first and '17s' not in first
    page.evaluate("queueWave.operational_state_since='2020-01-01T00:00:00Z';renderTransferQueue({project_id:null,waves:[queueWave],continuous_lane:{}})")
    assert row.inner_text()==first
    page.evaluate("items[0].operational_state_since=null;renderTransferQueue({project_id:null,waves:[queueWave],continuous_lane:{}})")
    page.wait_for_function("[...document.querySelectorAll('.restore-operation tbody tr')].some(r=>r.textContent.includes('#109')&&r.textContent.includes('—'))")
    page.close()


def test_slow_restore_monitor_keeps_previous_rows_until_late_response(browser):
    page=setup(browser)
    page.evaluate('''() => {
      const original=window.setTimeout;window.delayedNotices={};
      window.setTimeout=(fn,delay,...args)=>{
        if(delay===120000||delay===300000){delayedNotices[delay]=fn;return original(()=>{},delay)}
        return original(fn,delay,...args);
      };
      window.deferRead=true;
      renderTransferQueue({project_id:null,waves:[],continuous_lane:{}});
    }''')
    page.wait_for_function('window.finishRead !== undefined')
    page.evaluate('delayedNotices[120000]()')
    assert 'demorando' in page.locator('[data-restore-monitor-progress]').inner_text()
    assert '#109' in page.locator('.restore-operation').inner_text()
    page.evaluate('delayedNotices[300000]()')
    assert 'pendente' in page.locator('[data-restore-monitor-progress]').inner_text()
    page.evaluate('finishRead()')
    page.wait_for_function("!document.querySelector('[data-restore-monitor-progress]')")
    assert '#109' in page.locator('.restore-operation').inner_text()


def test_restore_monitor_retries_admission_without_erasing_previous_rows(browser):
    page=setup(browser)
    page.evaluate('''() => {
      const originalApi=window.api,originalTimer=window.setTimeout;window.monitorAttempts=0;
      window.setTimeout=(fn,delay,...args)=>{
        if(delay>=5000&&delay<=6000){window.resumeMonitor=fn;return originalTimer(()=>{},delay)}
        return originalTimer(fn,delay,...args);
      };
      window.api=async(path,options)=>{
        if(path.startsWith('/api/restore-monitor')&&++monitorAttempts===1)
          return {raijin_async_read:{state:'WAITING',retry_after_seconds:5}};
        return originalApi(path,options);
      };
      renderTransferQueue({project_id:null,waves:[],continuous_lane:{}});
    }''')
    page.wait_for_function('window.resumeMonitor !== undefined')
    assert '#109' in page.locator('.restore-operation').inner_text()
    page.evaluate('resumeMonitor()')
    page.wait_for_function('window.monitorAttempts===2')
    assert '#109' in page.locator('.restore-operation').inner_text()


def test_completed_and_paused_waves_remain_and_only_completed_gets_remove_button(browser):
    page=setup(browser)
    assert page.locator('.restore-operation .queue-wave-link').all_text_contents()==['#109','#111','#112','#113','#110']
    assert page.locator('.restore-monitor-dismiss').count()==1
    completed=page.locator('.restore-monitor-dismiss').locator('xpath=ancestor::tr')
    assert 'COMPLETED' in completed.inner_text() and '100%' in completed.inner_text()
    assert page.get_by_role('button',name='Próxima página',exact=True).is_enabled()
    page.get_by_role('button',name='Próxima página',exact=True).click()
    page.wait_for_function("document.querySelector('.restore-operation .queue-wave-link')?.textContent==='#150'")
    assert page.locator('.restore-monitor-dismiss').count()==0
    page.get_by_role('button',name='Página anterior',exact=True).click()
    page.wait_for_function("Boolean(document.querySelector('.restore-monitor-dismiss'))")
    assert '#110' in page.locator('.restore-operation').inner_text()
    page.close()


def test_dismiss_requires_confirmation_and_json_ack_then_stays_removed_on_refresh(browser):
    page=setup(browser)
    page.evaluate('confirmed=false')
    page.get_by_role('button',name='Remover wave #110 somente desta lista',exact=True).click()
    assert not page.evaluate("calls.some(call=>call.options.method==='POST')")
    page.evaluate('confirmed=true')
    page.get_by_role('button',name='Remover wave #110 somente desta lista',exact=True).click()
    page.wait_for_function("!document.querySelector('.restore-monitor-dismiss')")
    posted=page.evaluate("calls.find(call=>call.options.method==='POST')")
    assert posted['options']['headers']['content-type']=='application/json'
    assert posted['options']['body']=='{"confirmed":true}'
    page.evaluate('renderTransferQueue({project_id:null,waves:[],continuous_lane:{}})')
    page.wait_for_function("document.querySelector('.restore-operation .queue-wave-link')?.textContent==='#109'")
    assert '#110' not in page.locator('.restore-operation').inner_text()
    page.close()


def test_failed_removal_preserves_wave_and_viewer_cannot_mutate(browser):
    page=setup(browser)
    page.evaluate('failRemoval=true')
    page.get_by_role('button',name='Remover wave #110 somente desta lista',exact=True).click()
    page.get_by_role('alert').wait_for()
    assert '#110' in page.locator('.restore-operation').inner_text()
    assert page.get_by_role('button',name='Remover wave #110 somente desta lista',exact=True).is_enabled()
    page.close()
    viewer=setup(browser,'VIEWER')
    assert viewer.get_by_role('button',name='Remover wave #110 somente desta lista',exact=True).is_disabled()
    assert not viewer.evaluate("calls.some(call=>call.options.method==='POST')")
    viewer.close()


def test_scoped_render_does_not_interrupt_global_read(browser):
    page=setup(browser)
    page.evaluate("deferRead=true;renderTransferQueue({project_id:null,waves:[],continuous_lane:{}})")
    page.wait_for_function('Boolean(window.finishRead)')
    page.evaluate("renderTransferQueue({project_id:2,waves:[],continuous_lane:{}});finishRead()")
    page.wait_for_function("document.querySelector('.restore-operation .queue-wave-link')?.textContent==='#109'")
    assert '#110' in page.locator('.restore-operation').inner_text()
    page.close()


def test_project_change_does_not_invalidate_global_monitor_read(browser):
    page=setup(browser)
    page.evaluate('''()=>{
      window.raijinSelectedProjectId='1';
      window.api=async(path,options={})=>{
        if(!window.finishOldScope){window.oldSignal=options.signal;return new Promise(resolve=>window.finishOldScope=()=>resolve({
          project_id:null,items:[{wave_id:57,status:'TRANSFER_DRAINING'},{wave_id:58,status:'TRANSFER_DRAINING'}],
          page:1,total_items:2,total_pages:1}));}
        return {project_id:null,items:[67,109,110,111,68].map(wave_id=>({wave_id,status:'RESTORING'})),
          page:1,total_items:55,total_pages:11};
      };
      renderTransferQueue({project_id:null,waves:[],continuous_lane:{}});
    }''')
    page.wait_for_function('Boolean(window.finishOldScope)')
    page.evaluate('''()=>{window.raijinSelectedProjectId='2';
      document.dispatchEvent(new CustomEvent('raijin:project-changed',{detail:{projectId:'2'}}));}''')
    assert not page.evaluate('oldSignal.aborted')
    page.evaluate('finishOldScope()')
    page.wait_for_function("document.querySelector('.restore-operation .queue-wave-link')?.textContent==='#57'")
    page.evaluate('renderTransferQueue({project_id:null,waves:[],continuous_lane:{}})')
    page.wait_for_function("document.querySelector('.restore-monitor-page')?.textContent==='1/11'")
    assert page.locator('.restore-operation .queue-wave-link').all_text_contents()==['#67','#109','#110','#111','#68']
    page.close()


@pytest.mark.parametrize('damage',['wrong-project','missing-project','partial-page','wrong-page','bad-total'])
def test_mismatched_or_partial_response_preserves_the_confirmed_page(browser,damage):
    page=setup(browser)
    page.evaluate('''damage=>{
      window.api=async()=>{
        const result={project_id:null,items:[...items],page:1,total_pages:11,total_items:55};
        if(window.damage==='wrong-project')return {...result,project_id:1,items:items.slice(0,2),total_pages:1,total_items:2};
        if(window.damage==='missing-project')delete result.project_id;
        if(window.damage==='partial-page')result.items=items.slice(0,2);
        if(window.damage==='wrong-page')result.page=2;
        if(window.damage==='bad-total')result.total_items=-1;
        return result;
      };
      window.damage='';renderTransferQueue({project_id:null,waves:[],continuous_lane:{}});
      window.nextDamage=damage;
    }''',damage)
    page.wait_for_function("document.querySelector('.restore-monitor-page')?.textContent==='1/11'")
    before=page.locator('.restore-operation .queue-wave-link').all_text_contents()
    page.evaluate("damage=nextDamage;renderTransferQueue({project_id:null,waves:[],continuous_lane:{}})")
    page.get_by_role('alert').wait_for()
    assert page.locator('.restore-operation .queue-wave-link').all_text_contents()==before
    assert page.locator('.restore-monitor-page').inner_text()=='1/11'
    assert '55 wave(s)' in page.locator('.restore-operation').inner_text()
    # A subsequent valid refresh recovers without a manual reload.
    page.evaluate("damage='';renderTransferQueue({project_id:null,waves:[],continuous_lane:{}})")
    page.wait_for_function("!document.querySelector('.restore-operation [role=alert]')")
    assert page.locator('.restore-operation .queue-wave-link').all_text_contents()==before
    page.close()


def test_global_read_survives_changes_to_the_selected_project(browser):
    page=setup(browser)
    page.evaluate('''()=>{
      window.raijinSelectedProjectId='1';window.visits=0;
      window.api=async(path,options={})=>{
        if(++visits===1)return new Promise(resolve=>window.finishPriorVisit=()=>resolve({
          project_id:null,items:[{wave_id:57,status:'TRANSFER_DRAINING'},{wave_id:58,status:'TRANSFER_DRAINING'}],
          page:1,total_items:2,total_pages:1}));
        return {project_id:null,items:[...items],page:1,total_items:55,total_pages:11};
      };
      renderTransferQueue({project_id:null,waves:[],continuous_lane:{}});
    }''')
    page.wait_for_function('Boolean(window.finishPriorVisit)')
    page.evaluate('''()=>{for(const project of ['2','1']){
      window.raijinSelectedProjectId=project;
      document.dispatchEvent(new CustomEvent('raijin:project-changed',{detail:{projectId:project}}));
    }}''')
    page.evaluate('finishPriorVisit()')
    page.wait_for_function("document.querySelector('.restore-operation .queue-wave-link')?.textContent==='#57'")
    page.close()


def test_project_change_does_not_cancel_confirmed_global_dismissal(browser):
    page=setup(browser)
    page.evaluate('''()=>{window.ask=()=>new Promise(resolve=>window.finishAsk=resolve)}''')
    page.get_by_role('button',name='Remover wave #110 somente desta lista',exact=True).click()
    page.wait_for_function('Boolean(window.finishAsk)')
    page.evaluate('''()=>{window.raijinSelectedProjectId='2';
      document.dispatchEvent(new CustomEvent('raijin:project-changed',{detail:{projectId:'2'}}));
      finishAsk(true);}''')
    page.wait_for_function("calls.some(call=>call.options.method==='POST')")
    page.close()


@pytest.mark.parametrize('remaining',[0,2,5])
def test_valid_count_reduction_and_last_page_clamp_are_not_rejected(browser,remaining):
    page=setup(browser)
    page.get_by_role('button',name='Próxima página',exact=True).click()
    page.wait_for_function("document.querySelector('.restore-monitor-page')?.textContent==='2/2'")
    page.evaluate('''remaining=>{
      window.api=async()=>({project_id:null,items:items.slice(0,remaining),page:1,total_pages:1,total_items:remaining});
      renderTransferQueue({project_id:null,waves:[],continuous_lane:{}});
    }''',remaining)
    page.wait_for_function("document.querySelector('.restore-monitor-page')?.textContent==='1/1'")
    assert page.locator('.restore-operation .queue-wave-link').count()==remaining
    assert page.locator('.restore-operation [role=alert]').count()==0
    page.close()


def test_live_restore_clock_is_preserved_but_completed_clock_never_keeps_running(browser):
    page=setup(browser)
    page.evaluate('''renderTransferQueue({project_id:null,continuous_lane:{},waves:[
      {wave_id:109,status:'RESTORING',operational_state:'RESTORING',
        restore:{requested_at:'2026-12-05T00:00:00Z'}},
      {wave_id:110,status:'TRANSFER_DRAINING',operational_state:'TRANSFER DRAINING',
        operational_state_since:'2026-12-05T00:00:00Z'}
    ]})''')
    page.wait_for_function("document.querySelector('.restore-operation [data-clock-at=\"2026-12-05T00:00:00Z\"]')")
    finished=page.locator('.restore-monitor-dismiss').locator('xpath=ancestor::tr')
    assert 'COMPLETED' in finished.inner_text()
    assert finished.locator('[data-restore-clock]').get_attribute('data-clock-at')==''
    page.close()


def test_persisted_monitor_shows_its_asof_and_staleness_and_preserves_rows_on_preparing(browser):
    page=setup(browser)
    page.evaluate('''window.api=async()=>({project_id:null,items:[...items],page:1,total_pages:1,total_items:items.length,
      read_model:{availability:'STALE',computed_at:'2026-12-06T12:00:00Z'}});
      renderTransferQueue({project_id:null,waves:[],continuous_lane:{}})''')
    page.wait_for_function("document.querySelector('.restore-monitor-publication.warning')?.textContent.includes('Dados desatualizados')")
    assert '2026' in page.locator('.restore-monitor-publication').inner_text()
    page.evaluate('''window.api=async()=>{const failure=new Error('Informações persistidas em preparação');failure.status=503;throw failure;};
      renderTransferQueue({project_id:null,waves:[],continuous_lane:{}})''')
    page.get_by_role('alert').wait_for()
    assert 'Informações persistidas em preparação' in page.get_by_role('alert').inner_text()
    assert page.locator('.restore-operation .queue-wave-link').all_text_contents()==['#109','#111','#112','#113','#110']
    page.close()


def test_restore_monitor_recovers_transient_failure_after_project_change(browser):
    page=setup(browser)
    page.evaluate('''()=>{
      const original=window.api,timer=window.setTimeout;window.monitorAttempts=0;window.oldMonitorAttempts=0;window.monitorFail=true;
      window.setTimeout=(fn,ms,...args)=>timer(fn,ms>=5000&&ms<11000?40:ms,...args);
      window.api=async(path,options)=>{
        if(path.startsWith('/api/restore-monitor')){monitorAttempts++;if(!path.includes('project_id=42'))oldMonitorAttempts++;
          if(monitorFail){const failure=Error('temporário');failure.status=503;throw failure}}
        return original(path,options);
      };
      renderTransferQueue({project_id:null,waves:[],continuous_lane:{}});
    }''')
    page.get_by_role('alert').wait_for()
    assert '#109' in page.locator('.restore-operation').inner_text()
    page.evaluate('monitorFail=false')
    page.wait_for_function("monitorAttempts>=2 && !document.querySelector('.restore-operation [role=alert]')")
    page.evaluate('''()=>{monitorFail=true;renderTransferQueue({project_id:null,waves:[],continuous_lane:{}})}''')
    page.wait_for_function('monitorAttempts>=3')
    page.evaluate('''()=>{raijinSelectedProjectId=42;document.dispatchEvent(new Event('raijin:project-changed'))}''')
    page.evaluate('monitorFail=false')
    page.wait_for_function("monitorAttempts>=4 && !document.querySelector('.restore-operation [role=alert]')")
    page.close()


def test_restore_monitor_retry_waits_for_queue_view(browser):
    page=setup(browser)
    page.evaluate('''()=>{
      const original=window.api,timer=window.setTimeout;window.monitorAttempts=0;
      const view=document.createElement('div');view.id='view-queue';view.className='active';document.body.append(view);
      window.setTimeout=(fn,ms,...args)=>{if(ms>=5000&&ms<7000){window.resumeMonitorRetry=fn;return timer(()=>{},ms)}return timer(fn,ms,...args)};
      window.api=async(path,options)=>{
        if(path.startsWith('/api/restore-monitor')&&++monitorAttempts===1){const e=Error('temporário');e.status=503;throw e}
        return original(path,options);
      };
      renderTransferQueue({project_id:null,waves:[],continuous_lane:{}});
    }''')
    page.get_by_role('alert').wait_for()
    page.evaluate("document.querySelector('#view-queue').classList.remove('active')")
    page.wait_for_function('typeof resumeMonitorRetry === "function"')
    page.evaluate('resumeMonitorRetry()')
    page.wait_for_timeout(180)
    assert page.evaluate('monitorAttempts')==1
    page.evaluate("document.querySelector('#view-queue').classList.add('active')")
    page.wait_for_function("monitorAttempts===2 && !document.querySelector('.restore-operation [role=alert]')")
    page.close()


def test_restore_monitor_waiting_response_does_not_poll_hidden_queue(browser):
    page=setup(browser)
    page.evaluate('''()=>{
      const original=window.api,timer=window.setTimeout;window.monitorAttempts=0;
      const view=document.createElement('div');view.id='view-queue';view.className='active';document.body.append(view);
      window.setTimeout=(fn,ms,...args)=>{if(ms>=5000&&ms<7000){window.resumeMonitorRetry=fn;return timer(()=>{},ms)}return timer(fn,ms,...args)};
      window.api=async(path,options)=>{
        if(path.startsWith('/api/restore-monitor')&&++monitorAttempts===1)
          return {raijin_async_read:{state:'WAITING',retry_after_seconds:5}};
        return original(path,options);
      };
      renderTransferQueue({project_id:null,waves:[],continuous_lane:{}});
    }''')
    page.wait_for_function('monitorAttempts===1')
    page.evaluate("document.querySelector('#view-queue').classList.remove('active')")
    page.wait_for_function('typeof resumeMonitorRetry === "function"')
    page.evaluate('resumeMonitorRetry()')
    page.wait_for_timeout(180)
    assert page.evaluate('monitorAttempts')==1
    page.evaluate("document.querySelector('#view-queue').classList.add('active')")
    page.wait_for_function('monitorAttempts===2')
    page.close()


def test_api_order_is_not_resorted_by_volatile_queue_progress_or_schedules(browser):
    page=setup(browser)
    page.evaluate('''()=>{
      items=[
        {wave_id:900,status:'TRANSFERRING'},
        {wave_id:100,status:'RESTORING'},
        {wave_id:101,status:'RESTORING'},
        {wave_id:50,status:'RESTORE_SCHEDULED'},
        {wave_id:1,status:'COMPLETED',can_dismiss:true}];
      renderTransferQueue({project_id:null,continuous_lane:{},waves:[
        {wave_id:101,status:'RESTORING',restore:{available_objects:999999,earliest_expiry_at:'2026-12-06'}},
        {wave_id:100,status:'RESTORING',restore:{available_objects:1}},
        {wave_id:1,status:'COMPLETED',restore:{available_objects:99999999}}]});
    }''')
    page.wait_for_function("document.querySelector('.restore-operation .queue-wave-link')?.textContent==='#900'")
    expected=['#900','#100','#101','#50','#1']
    assert page.locator('.restore-operation .queue-wave-link').all_text_contents()==expected
    page.evaluate('''renderTransferQueue({project_id:null,continuous_lane:{},waves:[
      {wave_id:101,status:'RESTORING',restore:{available_objects:0}},
      {wave_id:100,status:'RESTORING',restore:{available_objects:1000000}}]})''')
    assert page.locator('.restore-operation .queue-wave-link').all_text_contents()==expected
    assert len(page.locator('.restore-operation tbody tr').all())==5
    assert page.evaluate("calls.filter(c=>!c.options.method).every(c=>c.path.includes('limit=5')&&!c.path.includes('after_id'))")
    page.close()


def test_paging_and_refresh_keep_last_good_rows_until_success_or_on_failure(browser):
    page=setup(browser)
    before=page.locator('.restore-operation .queue-wave-link').all_text_contents()
    page.evaluate('deferRead=true')
    page.get_by_role('button',name='Próxima página',exact=True).click()
    page.wait_for_function('Boolean(window.finishRead)')
    assert page.locator('.restore-operation .queue-wave-link').all_text_contents()==before
    assert page.locator('.restore-monitor-page').inner_text()=='1/2'
    assert page.get_by_role('button',name='Próxima página',exact=True).is_disabled()
    page.evaluate('finishRead()')
    page.wait_for_function("document.querySelector('.restore-monitor-page').textContent==='2/2'")
    assert page.locator('.restore-operation .queue-wave-link').all_text_contents()==['#150']
    page.evaluate('deferRead=false;failRead=true')
    page.get_by_role('button',name='Página anterior',exact=True).click()
    page.get_by_role('alert').wait_for()
    assert page.locator('.restore-operation .queue-wave-link').all_text_contents()==['#150']
    assert page.locator('.restore-monitor-page').inner_text()=='2/2'
    page.evaluate('renderTransferQueue({project_id:null,waves:[],continuous_lane:{}})')
    assert page.locator('.restore-operation .queue-wave-link').all_text_contents()==['#150']
    page.close()


@pytest.mark.parametrize('width',[1440,390])
def test_page_controls_are_centered_and_accessible(browser,width):
    page=setup(browser);page.set_viewport_size({'width':width,'height':900})
    nav=page.get_by_role('navigation',name='Páginas do acompanhamento de waves')
    assert nav.locator('[data-page-action]').evaluate_all(
        'buttons=>buttons.map(button=>button.dataset.pageAction)') == ['first','previous','next','last']
    assert nav.locator('button svg').count()==4
    assert nav.locator('[data-page-action]').evaluate_all(
        'buttons=>buttons.every(b=>Math.abs(b.offsetHeight-1.2*parseFloat(getComputedStyle(b).fontSize))<1)')
    assert nav.locator('.restore-monitor-page').inner_text()=='1/2'
    box=nav.bounding_box();label=nav.locator('.restore-monitor-page').bounding_box()
    assert abs((box['x']+box['width']/2)-(label['x']+label['width']/2))<2
    assert page.get_by_role('button',name='Página anterior',exact=True).is_disabled()
    assert page.evaluate('document.documentElement.scrollWidth<=innerWidth')
    page.close()


@pytest.mark.parametrize('width', [1440, 390])
def test_monitor_keeps_five_fixed_slots_and_pager_position(browser, width):
    page = setup(browser)
    page.set_viewport_size({'width': width, 'height': 950})
    panel = page.locator('.restore-operation')
    nav = panel.locator('.restore-monitor-navigation')

    def geometry():
        return panel.evaluate("""panel => {
          const top = panel.getBoundingClientRect().top;
          return [...panel.querySelectorAll('tbody tr, nav [data-page-action]')].map(node => {
            const rect = node.getBoundingClientRect();
            return [rect.top - top, rect.height];
          });
        }""")

    full = geometry()
    assert len(full) == 5 + 4
    assert len({height for _, height in full[:5]}) == 1
    page.evaluate("""items[0].status='RESTORE_REAPPROVAL_REQUIRED';
                     items[1].status='RESTORE_REQUEST_FAILED';
                     raijinRefreshRestoreMonitor()""")
    panel.locator('.queue-state').filter(has_text='REAPPROVAL').wait_for()
    assert geometry() == full
    nav.locator('[data-page-action=last]').click()
    nav.get_by_text('2/2').wait_for()
    assert panel.locator('tbody .queue-wave-link').all_text_contents() == ['#150']
    assert panel.locator('tbody tr[aria-hidden=true]').count() == 4
    assert geometry() == full
    page.evaluate("monitorLocale='en-US';document.dispatchEvent(new Event('raijin:language-changed'))")
    assert nav.get_by_role('button', name='First page').is_enabled()
    assert geometry() == full
    page.evaluate('items=[]; raijinRefreshRestoreMonitor()')
    nav.get_by_text('1/1').wait_for()
    assert panel.locator('tbody .queue-wave-link').count() == 0
    assert panel.locator('tbody .hint').is_visible()
    assert geometry() == full
    page.close()


def test_monitor_jumps_to_last_and_first_page_without_intermediate_reads(browser):
    page=setup(browser)
    page.evaluate("""()=>{
      window.api=async path=>{
        calls.push({path});
        const number=Number(new URL(path,'http://local').searchParams.get('page'));
        return {project_id:null,page:number,total_pages:11,total_items:54,
                items:number===11?items.slice(0,4):items};
      };
      raijinRefreshRestoreMonitor();
    }""")
    nav=page.locator('.restore-monitor-navigation')
    nav.get_by_text('1/11').wait_for()
    assert nav.get_by_role('button',name='Primeira página').is_disabled()
    nav.get_by_role('button',name='Última página').click()
    nav.get_by_text('11/11').wait_for()
    page.evaluate("monitorLocale='en-US';document.dispatchEvent(new Event('raijin:language-changed'))")
    assert nav.get_by_role('button',name='Last page').is_disabled()
    nav.get_by_role('button',name='First page').click()
    nav.get_by_text('1/11').wait_for()
    assert page.evaluate("calls.slice(1).map(c=>c.path)") == [
        f'/api/restore-monitor?page={n}&limit=5' for n in (1,11,1)]
    page.close()


def test_global_queue_fetch_failure_does_not_erase_restore_rows(browser):
    page=setup(browser)
    page.evaluate('''()=>{window.queuePanelReader=RaijinPanelReads.create({path:'/api/transfer-queue',
      target:'#transfer-queue',render:renderTransferQueue});
      window.queueRead=api;window.api=async(path,options)=>path==='/api/transfer-queue'
        ? {project_id:null,waves:[],continuous_lane:{}} : queueRead(path,options);}''')
    page.evaluate('async()=>{await queuePanelReader.load();window.api=async()=>{throw new Error("network failed")}}')
    before=page.locator('.restore-operation .queue-wave-link').all_text_contents()
    page.evaluate('async()=>{await queuePanelReader.load();await queuePanelReader.load()}')
    assert page.locator('.restore-operation .queue-wave-link').all_text_contents()==before
    assert page.locator('[data-panel-read-error]').count()==1
    assert 'dados anteriores preservados' in page.get_by_role('status').inner_text()
    page.evaluate('''async()=>{
      window.api=async(path,options)=>path==='/api/transfer-queue'
        ? {project_id:null,waves:[],continuous_lane:{}} : queueRead(path,options);
      await queuePanelReader.load();
    }''')
    assert page.locator('[data-panel-read-error]').count()==0
    assert page.locator('.restore-operation .queue-wave-link').all_text_contents()==before
    page.close()


def test_read_started_before_dismissal_cannot_resurrect_completed_wave(browser):
    page=setup(browser)
    page.evaluate('deferRead=true;renderTransferQueue({project_id:null,waves:[],continuous_lane:{}})')
    page.wait_for_function('Boolean(window.finishRead)')
    page.evaluate('window.oldRead=finishRead;deferRead=false')
    page.get_by_role('button',name='Remover wave #110 somente desta lista',exact=True).click()
    page.wait_for_function("!document.querySelector('.restore-monitor-dismiss')")
    page.evaluate('oldRead()')
    assert '#110' not in page.locator('.restore-operation').inner_text()
    page.close()


def test_large_statistics_and_dismiss_button_do_not_overlap_adjacent_columns(browser):
    page=setup(browser)
    page.evaluate('''()=>{
      items[0]={...items[0],total_files:7654322,total_bytes:1.27*1024**5,
        restored_files:6543210,restored_bytes:900*1024**4,
        transferred_files:1234567,transferred_bytes:80*1024**4};
      renderTransferQueue({project_id:null,waves:[],continuous_lane:{}});
    }''')
    page.wait_for_function("document.querySelector('.restore-operation').textContent.includes('1,27 PB')")
    assert page.locator('.restore-operation .queue-metric-line>span').evaluate_all('''items=>items.every(item=>{
      const box=item.getBoundingClientRect(),cell=item.closest('td').getBoundingClientRect();
      return box.left>=cell.left && box.right<=cell.right;
    })''')
    page.close()
