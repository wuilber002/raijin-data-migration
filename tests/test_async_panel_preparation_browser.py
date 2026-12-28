"""The async pilot keeps one read alive and accepts a late result."""
import os
import json
from pathlib import Path

import pytest

pytestmark = pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER') != '1', reason='Opt-in Chromium')


def install_wave_control_feedback(page, shell):
    start = shell.index('const waveControlCopy=')
    page.add_script_tag(content=shell[start:shell.index('async function deleteWave(', start)])


def test_wave_reprocess_preview_rejects_stale_and_invalid_then_submits_once():
    playwright=pytest.importorskip('playwright.sync_api')
    shell=Path('app/static/index.html').read_text()
    with playwright.sync_playwright() as runner:
        browser=runner.chromium.launch(headless=True)
        page=browser.new_page()
        page.set_content('<div id="waves">anterior</div><p id="confirm-modal-message"></p>'
                         '<button id="confirm-modal-submit"></button>')
        catalogs = {locale: json.loads(Path(f'app/static/locales/{locale}.json').read_text())
                    for locale in ('en-US', 'pt-BR')}
        page.evaluate(r"""catalogs=>{
          window.language='pt-BR';
          window.t=(key,values={})=>(catalogs[language][key]||key).replace(/{{(\w+)}}/g,(_,name)=>values[name]??'');
        }""", catalogs)
        page.evaluate('''()=>{
          window.$=s=>document.querySelector(s);window.selectedSource=1;window.selectedWave=null;
          window.fmt=window.bytes=String;window.errors=[];window.posts=[];window.reads=[];
          window.say=(msg,error)=>{if(error)errors.push(typeof msg==='function'?msg():msg)};
          window.loadWaves=window.loadTasks=window.loadHealth=window.loadEvents=async()=>{};
          window.questions=[];window.ask=async msg=>{questions.push(msg);return true};
          window.api=async(path,opts)=>{
            if(opts.method==='POST'){posts.push([path,opts.body?JSON.parse(opts.body):null]);return {affected_objects:1}}
            return new Promise(resolve=>reads.push({resolve,opts}))
          };
          window.valid={wave_id:7,affected_objects:1,affected_bytes:2,requires_approval:true,
            single_wave_validation_required:true,single_wave_validation_available:true};
          window.start=()=>{window.pending=waveAction(7,'reprocess');waveAction(7,'reprocess')};
        }''')
        page.add_script_tag(content=Path('app/static/console-panel-reads.js').read_text())
        helper=shell.index('async function confirmLocalizedAction(')
        page.add_script_tag(content=shell[helper:shell.index('\n}',helper)+2])
        install_wave_control_feedback(page, shell)
        page.add_script_tag(content=shell[shell.index('let reprocessFlight='):shell.index('function scopedPanelLoader')])
        page.evaluate('start()')
        page.wait_for_function('reads.length===1')
        page.evaluate("()=>{document.dispatchEvent(new Event('raijin:view-changed'));return pending}")
        assert page.evaluate('reads[0].opts.signal.aborted')
        page.evaluate('reads[0].resolve(valid);start()')
        page.wait_for_function('reads.length===2')
        page.evaluate('reads[1].resolve({...valid,affected_objects:null});pending')
        assert page.evaluate('[questions.length,posts.length,errors.length]')==[0,0,1]
        page.evaluate('start()')
        page.wait_for_function('reads.length===3')
        page.evaluate('reads[2].resolve(valid);pending')
        assert page.evaluate('reads.every(r=>r.opts.managedRead)&&questions.length===2')
        assert page.evaluate('posts')==[['/api/waves/7/reprocess',{'approve_new_restore':True,'validate_single_wave':True}]]
        page.evaluate('window.ask=async msg=>{questions.push(msg);return false};start()')
        page.wait_for_function('reads.length===4')
        page.evaluate('reads[3].resolve({...valid,single_wave_validation_required:false,rejected_attempt_id:32});pending')
        assert page.evaluate("questions.at(-1).includes('#32')&&posts.length===1")
        page.evaluate('window.ask=async()=>true;start()')
        page.wait_for_function('reads.length===5')
        page.evaluate('reads[4].resolve({...valid,single_wave_validation_required:false,rejected_attempt_id:32});pending')
        assert page.evaluate('posts[1][1]')=={'approve_new_restore':True,'rejected_attempt_id':32}
        page.evaluate("""()=>{
          window.ask=(message,options)=>new Promise(resolve=>{
            window.answer=resolve;questions.push([message,options.confirmLabel]);
            $('#confirm-modal-message').textContent=message;
            $('#confirm-modal-submit').textContent=options.confirmLabel;
          });
          window.ordinary={...valid,requires_approval:false,single_wave_validation_required:false};
          start();
        }""")
        page.wait_for_function('reads.length===6')
        page.evaluate('reads[5].resolve(ordinary)')
        page.wait_for_function('typeof answer==="function"')
        assert page.evaluate('questions.at(-1)') == [
            'Reprocessar a wave #7 e reagendar os arquivos afetados?', 'Reprocessar wave',
        ]
        assert page.evaluate('posts.length') == 2
        page.evaluate("language='en-US';document.dispatchEvent(new Event('raijin:language-changed'))")
        assert page.locator('#confirm-modal-message').inner_text() == 'Reprocess wave #7 and reschedule the affected files?'
        assert page.locator('#confirm-modal-submit').inner_text() == 'Reprocess wave'
        assert page.evaluate('[reads.length,posts.length]') == [6,2]
        page.evaluate('answer(false);pending')
        assert page.evaluate('posts.length') == 2
        page.evaluate("window.language='en-US';window.answer=null;start()")
        page.wait_for_function('reads.length===7')
        page.evaluate('reads[6].resolve(ordinary)')
        page.wait_for_function('typeof answer==="function"')
        assert page.evaluate('questions.at(-1)') == [
            'Reprocess wave #7 and reschedule the affected files?', 'Reprocess wave',
        ]
        page.evaluate('answer(true);pending')
        assert page.evaluate('posts')[-1] == ['/api/waves/7/reprocess', None]
        assert page.evaluate('posts.length') == 3
        assert page.locator('#waves').inner_text()=='anterior'
        browser.close()


def test_express_restore_guard_localizes_before_confirmation_without_post():
    from test_copy_retry_browser import install_locale

    playwright = pytest.importorskip('playwright.sync_api')
    shell = Path('app/static/index.html').read_text()
    with playwright.sync_playwright() as runner:
        browser = runner.chromium.launch(headless=True)
        page = browser.new_page()
        page.route('**/*', lambda route: route.fulfill(content_type='text/html', body='<div id="waves"></div>'))
        page.goto('http://raijin.test/')
        install_locale(page)
        page.evaluate("""() => {
            window.$ = s => document.querySelector(s);
            window.selectedSource = 1; window.calls = []; window.messages = [];
            window.projectScopedPath = path => path;
            window.say = (message, error) => messages.push([typeof message==='function'?message():message, error]);
            window.fetch = async (path, opts) => {
                calls.push([path, opts.method || 'GET']);
                return new Response(JSON.stringify({detail:{message:'fallback'}}),
                    {status:409, headers:{'X-Raijin-Error-Code':path.includes('reprocess')
                        ? 'EXPRESS_RESTORE_FORBIDDEN' : path.endsWith('/resume')
                        ? 'EXPRESS_WAVE_HELD' : 'EXPRESS_BATCH_OWNED'}});
            };
        }""")
        page.add_script_tag(content=shell[shell.index('function apiErrorMessage('):
                                          shell.index('const consolePresenceStorageKey=')])
        page.add_script_tag(content=Path('app/static/console-panel-reads.js').read_text())
        install_wave_control_feedback(page, shell)
        page.add_script_tag(content=shell[shell.index('let reprocessFlight='):shell.index('function scopedPanelLoader')])
        for locale, text in (('en-US', 'Retry failed copy'), ('pt-BR', 'Retentar cópia com falha')):
            page.evaluate("""lang => {
                window.locale = lang;
                document.dispatchEvent(new Event('raijin:language-changed'));
                return waveAction(7, 'reprocess');
            }""", locale)
            message, error = page.evaluate('messages.at(-1)')
            assert error and text in message and 'STANDARD' in message and 'P0' in message
        assert page.evaluate('calls') == [['/api/waves/7/reprocess-preview?managed_read=true', 'GET']] * 2
        for locale, text in (('pt-BR', 'lote Express P0'), ('en-US', 'Express P0 batch')):
            message = page.evaluate("""async lang => {
                window.locale = lang;
                document.dispatchEvent(new Event('raijin:language-changed'));
                return api('/api/pipeline-runs/2/recovery-preview', {signal: new AbortController().signal})
                    .catch(error => error.message);
            }""", locale)
            assert text in message
            hold = page.evaluate("""() => api('/api/waves/7/resume', {method:'POST'})
                .catch(error => error.message)""")
            assert ('bloqueios ativos' if locale == 'pt-BR' else 'active holds') in hold
        browser.close()


def test_restore_evidence_control_translates_confirmation_and_only_posts_evidence():
    playwright=pytest.importorskip('playwright.sync_api')
    shell=Path('app/static/index.html').read_text()
    with playwright.sync_playwright() as runner:
        browser=runner.chromium.launch(headless=True)
        page=browser.new_page()
        page.set_content('<p id="confirm-modal-message"></p><button id="confirm-modal-submit"></button>')
        catalogs={locale:json.loads(Path(f'app/static/locales/{locale}.json').read_text())
                  for locale in ('en-US','pt-BR')}
        page.evaluate(r"""catalogs=>{
          window.language='pt-BR';window.fmt=String;window.calls=[];window.messages=[];
          window.selectedSource=1;window.selectedWave=7;window.raijinSelectedProjectId=2;
          window.t=(key,values={})=>(catalogs[language][key]||key).replace(/{{(\w+)}}/g,(_,name)=>values[name]??'');
          window.$=selector=>document.querySelector(selector);
          window.ask=(message,{confirmLabel})=>new Promise(resolve=>{
            $('#confirm-modal-message').textContent=message;
            $('#confirm-modal-submit').textContent=confirmLabel;
            window.answer=resolve;
          });
          window.api=async(path,{method})=>{calls.push({path,method});return {affected_objects:3}};
          window.say=message=>messages.push(typeof message==='function'?message():message);
          for(const name of ['closeWaveReportModal','loadWaves','loadTasks','loadHealth','loadEvents'])window[name]=()=>{};
        }""",catalogs)
        start=shell.index('async function confirmLocalizedAction(')
        page.add_script_tag(content=shell[start:shell.index('\n}',start)+2])
        start=shell.index('const waveControlCopy=')
        end=shell.index('async function deleteWave(',start)
        page.add_script_tag(content=shell[start:end])
        start=shell.index('async function retryRestoreEvidence(')
        page.add_script_tag(content=shell[start:shell.index('\n}',start)+2])
        page.evaluate('window.request=retryRestoreEvidence(7);undefined')
        assert 'não cria nem submete um novo restore' in page.locator('#confirm-modal-message').inner_text()
        page.evaluate("language='en-US';document.dispatchEvent(new Event('raijin:language-changed'))")
        assert 'does not create or submit a new restore' in page.locator('#confirm-modal-message').inner_text()
        assert page.locator('#confirm-modal-submit').inner_text()=='Check evidence again'
        assert page.evaluate('calls.length')==0
        page.evaluate('answer(true);request')
        assert page.evaluate('calls')==[{'path':'/api/waves/7/retry-restore-evidence','method':'POST'}]
        assert page.evaluate('messages')==['Evidence recovery queued for 3 object(s). No new restore was submitted.']
        browser.close()


def test_late_result_is_rendered_and_context_change_cancels():
    playwright = pytest.importorskip('playwright.sync_api')
    script = Path('app/static/console-panel-reads.js').read_text()
    with playwright.sync_playwright() as p:
        browser = p.chromium.launch(headless=True)
        page = browser.new_page()
        page.set_content('<div id="panel">anterior</div>')
        page.evaluate('''() => {
          window.raijinLocale=()=> 'pt-BR'; window.raijinSelectedProjectId='1';
          window.calls=[]; window.api=(path,options)=>new Promise((resolve,reject)=>{
            calls.push({resolve,options}); options.signal.addEventListener('abort',()=>reject(new DOMException('cancelled','AbortError')));
          });
        }''')
        page.add_script_tag(content=script)
        page.evaluate('''() => { window.reader=RaijinPanelReads.create({path:'/test',target:'#panel',asyncPreparation:true,
          render:data=>document.querySelector('#panel').textContent=data.value}); reader.load(); reader.load(); }''')
        assert page.evaluate('calls.length') == 1
        assert page.evaluate('calls[0].options.readTimeoutMs') == 0
        page.evaluate("calls[0].resolve({value:'recebido'})")
        page.wait_for_function("document.querySelector('#panel').textContent === 'recebido'")
        page.evaluate("() => {reader.load()}")
        page.wait_for_function('calls.length===2')
        page.evaluate("raijinSelectedProjectId='2'; reader.scopeChanged()")
        assert page.evaluate('calls[1].options.signal.aborted') is True
        browser.close()


def test_time_barriers_are_informational_and_clear_after_late_result():
    playwright = pytest.importorskip('playwright.sync_api')
    script = Path('app/static/console-panel-reads.js').read_text()
    with playwright.sync_playwright() as p:
        browser = p.chromium.launch(headless=True)
        page = browser.new_page()
        page.set_content('<div id="panel">dados anteriores</div>')
        page.evaluate('''() => {
          window.raijinLocale=()=> 'pt-BR'; window.raijinSelectedProjectId='1';
          window.timers={}; const original=window.setTimeout;
          window.setTimeout=(fn,ms,...args)=>[120000,300000].includes(ms)
            ? (timers[ms]=fn,ms) : original(fn,ms,...args);
          window.api=(path,options)=>new Promise(resolve=>{window.finish=resolve;window.signal=options.signal});
        }''')
        page.add_script_tag(content=script)
        page.evaluate('''() => {window.reader=RaijinPanelReads.create({path:'/test',target:'#panel',asyncPreparation:true,
          render:data=>document.querySelector('#panel').textContent=data.value}); reader.load()}''')
        assert page.locator('[role=status]').count() == 0
        page.evaluate('timers[120000]()')
        assert 'demorando' in page.locator('[role=status]').inner_text()
        assert page.locator('#panel').inner_text() == 'dados anteriores'
        page.evaluate('timers[300000]()')
        assert 'pendente' in page.locator('[role=status]').inner_text()
        assert not page.evaluate('signal.aborted')
        page.evaluate("finish({value:'resultado tardio'})")
        page.wait_for_function("document.querySelector('#panel').textContent === 'resultado tardio'")
        assert page.locator('[role=status]').count() == 0
        browser.close()


def test_first_failure_does_not_claim_to_preserve_nonexistent_data():
    playwright = pytest.importorskip('playwright.sync_api')
    with playwright.sync_playwright() as p:
        browser = p.chromium.launch(headless=True)
        page = browser.new_page()
        page.set_content('<div id="panel">Preparando…</div>')
        page.evaluate("() => {window.raijinLocale=()=> 'pt-BR';window.api=async()=>{throw Error('Falha real')}}")
        page.add_script_tag(content=Path('app/static/console-panel-reads.js').read_text())
        page.evaluate("RaijinPanelReads.create({path:'/test',target:'#panel',render:()=>{}}).load()")
        note=page.locator('[data-panel-read-error]')
        assert 'Informações indisponíveis' in note.inner_text()
        assert 'dados anteriores preservados' not in note.inner_text()
        browser.close()


def test_slow_read_admission_is_bounded_and_queued_cancellation_never_starts():
    playwright = pytest.importorskip('playwright.sync_api')
    with playwright.sync_playwright() as p:
        browser = p.chromium.launch(headless=True)
        page = browser.new_page()
        page.set_content('<div id="p0"></div><div id="p1"></div><div id="p2"></div><div id="p3"></div>')
        page.evaluate('''() => {
          window.calls=[];window.api=(path,options)=>new Promise(resolve=>calls.push({path,options,resolve}));
        }''')
        page.add_script_tag(content=Path('app/static/console-panel-reads.js').read_text())
        page.evaluate('''() => {
          window.readers=[0,1,2,3].map(i=>RaijinPanelReads.create({path:'/p'+i,target:'#p'+i,
            asyncPreparation:true,render:data=>document.querySelector('#p'+i).textContent=data.value}));
          readers.forEach(reader=>reader.load());
        }''')
        page.wait_for_function('calls.length===2')
        assert page.evaluate('calls.map(call=>call.path)') == ['/p0','/p1']
        page.evaluate('readers[2].reset()')
        page.evaluate("calls[0].resolve({value:'ok'})")
        page.wait_for_function('calls.length===3')
        assert page.evaluate('calls.map(call=>call.path)') == ['/p0','/p1','/p3']
        assert page.locator('#p0').inner_text() == 'ok'
        browser.close()


def test_failed_long_read_releases_its_slot_for_the_next_panel():
    playwright = pytest.importorskip('playwright.sync_api')
    with playwright.sync_playwright() as p:
        browser = p.chromium.launch(headless=True)
        page = browser.new_page()
        page.set_content('<div id="p0"></div><div id="p1"></div><div id="p2"></div>')
        page.evaluate('''() => {window.calls=[];window.api=(path,options)=>
          new Promise((resolve,reject)=>calls.push({path,resolve,reject}));}''')
        page.add_script_tag(content=Path('app/static/console-panel-reads.js').read_text())
        page.evaluate('''() => {
          [0,1,2].forEach(i=>RaijinPanelReads.create({path:'/p'+i,target:'#p'+i,
            asyncPreparation:true,render:()=>{}}).load());
        }''')
        page.wait_for_function('calls.length===2')
        page.evaluate("calls[0].reject(Error('falha real'))")
        page.wait_for_function('calls.length===3')
        assert page.evaluate('calls.map(call=>call.path)') == ['/p0','/p1','/p2']
        assert 'falha real' in page.locator('[data-panel-read-error="#p0"]').inner_text()
        browser.close()


def test_simultaneous_transient_retries_share_the_admission_limit():
    playwright = pytest.importorskip('playwright.sync_api')
    with playwright.sync_playwright() as p:
        browser = p.chromium.launch(headless=True)
        page = browser.new_page()
        page.set_content('<div id="p0"></div><div id="p1"></div><div id="p2"></div>')
        page.evaluate('''()=>{
          window.clock=100000;Date.now=()=>clock;Math.random=()=>0;window.timers=new Map();let next=1000;
          const set=window.setTimeout,clear=window.clearTimeout;
          window.setTimeout=(fn,ms,...args)=>ms>=5000?(timers.set(++next,{fn,ms}),next):set(fn,ms,...args);
          window.clearTimeout=id=>timers.delete(id)||clear(id);
          window.first=true;window.calls=[];window.api=path=>{
            if(first)return Promise.reject(Object.assign(Error('indisponível'),{status:503}));
            return new Promise(resolve=>calls.push({path,resolve}));
          };
        }''')
        page.add_script_tag(content=Path('app/static/console-panel-reads.js').read_text())
        page.evaluate('''async()=>{
          window.readers=[0,1,2].map(i=>RaijinPanelReads.create({path:'/p'+i,target:'#p'+i,
            asyncPreparation:true,managedRead:true,render:()=>{}}));
          await Promise.all(readers.map(reader=>reader.load()));first=false;clock+=5000;
          for(const [id,item] of [...timers.entries()])if(item.ms===5000){timers.delete(id);item.fn()}
        }''')
        page.wait_for_function('calls.length===2')
        assert page.evaluate('calls.map(call=>call.path)')==['/p0','/p1']
        page.evaluate("calls[0].resolve({value:'ok'})")
        page.wait_for_function('calls.length===3')
        assert page.evaluate('calls[2].path')=='/p2'
        browser.close()


def test_visibility_resume_obeys_global_admission_limit():
    playwright = pytest.importorskip('playwright.sync_api')
    with playwright.sync_playwright() as p:
        browser=p.chromium.launch(headless=True)
        page=browser.new_page()
        page.set_content(''.join(f'<div id="p{i}"></div>' for i in range(4)))
        page.evaluate('''() => {
          window.hiddenState=false;Object.defineProperty(document,'hidden',{configurable:true,get:()=>hiddenState});
          window.calls=[];window.api=(path,options)=>new Promise(resolve=>calls.push({path,signal:options.signal,resolve}));
        }''')
        page.add_script_tag(content=Path('app/static/console-panel-reads.js').read_text())
        page.evaluate('''() => {
          window.readers=[0,1,2,3].map(i=>RaijinPanelReads.create({path:'/p'+i,target:'#p'+i,
            asyncPreparation:true,render:data=>document.querySelector('#p'+i).textContent=data.value}));
          readers.forEach(reader=>reader.load());
        }''')
        page.wait_for_function('calls.length===2')
        page.evaluate("hiddenState=true;document.dispatchEvent(new Event('visibilitychange'))")
        assert page.evaluate('calls.every(item=>item.signal.aborted)')
        page.evaluate("hiddenState=false;document.dispatchEvent(new Event('visibilitychange'))")
        page.wait_for_function('calls.length===4')
        assert page.evaluate('calls.slice(2).filter(item=>!item.signal.aborted).length') == 2
        page.evaluate("calls[2].resolve({value:'ok'})")
        page.wait_for_function('calls.length===5')
        assert page.evaluate('calls.slice(3).filter(item=>!item.signal.aborted).length') == 2
        browser.close()


def test_light_host_status_does_not_wait_for_busy_database_read_slots():
    playwright = pytest.importorskip('playwright.sync_api')
    with playwright.sync_playwright() as p:
        browser = p.chromium.launch(headless=True)
        page = browser.new_page()
        page.set_content('<div id="p0"></div><div id="p1"></div><div id="host"></div>')
        page.evaluate('''() => {window.calls=[];window.api=(path,options)=>
          new Promise(resolve=>calls.push({path,options,resolve}));}''')
        page.add_script_tag(content=Path('app/static/console-panel-reads.js').read_text())
        page.evaluate('''() => {
          for(const id of ['p0','p1'])RaijinPanelReads.create({path:'/'+id,target:'#'+id,
            asyncPreparation:true,render:()=>{}}).load();
        }''')
        page.wait_for_function('calls.length===2')
        page.evaluate('''() => {
          RaijinPanelReads.create({path:'/host',target:'#host',asyncPreparation:true,coordinated:false,
            render:data=>document.querySelector('#host').textContent=data.value}).load();
        }''')
        page.wait_for_function('calls.length===3')
        assert set(page.evaluate('calls.map(call=>call.path)')) == {'/host','/p0','/p1'}
        assert page.evaluate("calls.find(call=>call.path==='/host').options.readTimeoutMs") == 0
        page.evaluate("calls.find(call=>call.path==='/host').resolve({value:'saudável'})")
        page.wait_for_function("document.querySelector('#host').textContent==='saudável'")
        browser.close()


def test_priority_favors_operations_but_old_waiting_reads_are_not_starved():
    playwright = pytest.importorskip('playwright.sync_api')
    with playwright.sync_playwright() as p:
        browser = p.chromium.launch(headless=True)
        page = browser.new_page()
        page.set_content(''.join(f'<div id="p{i}"></div>' for i in range(5)))
        page.evaluate('''() => {window.clockValue=100000;Date.now=()=>clockValue;window.calls=[];
          window.api=(path,options)=>new Promise(resolve=>calls.push({path,resolve}));}''')
        page.add_script_tag(content=Path('app/static/console-panel-reads.js').read_text())
        page.evaluate('''() => {window.readers=[0,1,2,3,4].map(i=>RaijinPanelReads.create({
          path:'/p'+i,target:'#p'+i,asyncPreparation:true,priority:i===2?3:0,render:()=>{}}));
          readers.slice(0,4).forEach(reader=>reader.load());}''')
        page.wait_for_function('calls.length===2')
        page.evaluate('calls[0].resolve({})')
        page.wait_for_function('calls.length===3')
        assert page.evaluate('calls[2].path') == '/p3'
        page.evaluate('''() => {clockValue+=90000;readers[4].load();calls[1].resolve({})}''')
        page.wait_for_function('calls.length===4')
        assert page.evaluate('calls[3].path') == '/p2'
        browser.close()


def test_server_pending_waits_without_error_then_renders_and_cancels_on_scope_change():
    playwright = pytest.importorskip('playwright.sync_api')
    with playwright.sync_playwright() as p:
        browser = p.chromium.launch(headless=True)
        page = browser.new_page()
        page.set_content('<div id="panel">valor anterior</div>')
        page.evaluate('''() => {
          const original=window.setTimeout, clear=window.clearTimeout;
          window.timers=new Map();let seq=1000000;Math.random=()=>0;
          window.setTimeout=(fn,ms,...args)=>ms>=5000?(timers.set(++seq,{fn,ms}),seq):original(fn,ms,...args);
          window.clearTimeout=id=>timers.has(id)?timers.delete(id):clear(id);
          window.calls=0;window.raijinSelectedProjectId='1';
          window.api=async()=>++calls===1?{raijin_async_read:{state:'WAITING',retry_after_seconds:5}}:{value:'chegou'};
        }''')
        page.add_script_tag(content=Path('app/static/console-panel-reads.js').read_text())
        page.evaluate('''() => {window.reader=RaijinPanelReads.create({path:'/test',target:'#panel',
          asyncPreparation:true,managedRead:true,render:data=>document.querySelector('#panel').textContent=data.value});reader.load()}''')
        page.wait_for_function('calls===1 && [...timers.values()].some(item=>item.ms===5000)')
        assert page.locator('#panel').inner_text() == 'valor anterior'
        assert page.locator('[data-panel-read-error]').count() == 0
        page.evaluate('''() => {const [id,item]=[...timers.entries()].find(([_id,t])=>t.ms===5000);timers.delete(id);item.fn()}''')
        page.wait_for_function("document.querySelector('#panel').textContent==='chegou'")
        assert page.evaluate('calls') == 2
        # A waiting retry belongs to its original context and must not run later.
        page.evaluate('''() => {window.api=async()=>{calls++;return {raijin_async_read:{state:'WAITING',retry_after_seconds:5}}};reader.load()}''')
        page.wait_for_function('calls===3 && [...timers.values()].some(item=>item.ms===5000)')
        page.evaluate("raijinSelectedProjectId='2';reader.scopeChanged()")
        assert not page.evaluate('[...timers.values()].some(item=>item.ms===5000)')
        browser.close()


def test_server_wait_keeps_original_two_and_five_minute_barriers_across_retries():
    playwright = pytest.importorskip('playwright.sync_api')
    with playwright.sync_playwright() as p:
        browser = p.chromium.launch(headless=True)
        page = browser.new_page()
        page.set_content('<div id="panel">anterior</div>')
        page.evaluate('''() => {
          const original=window.setTimeout, clear=window.clearTimeout;Math.random=()=>0;
          window.timers=new Map();let seq=1000000;
          window.setTimeout=(fn,ms,...args)=>ms>=5000?(timers.set(++seq,{fn,ms}),seq):original(fn,ms,...args);
          window.clearTimeout=id=>timers.has(id)?timers.delete(id):clear(id);
          window.calls=0;window.raijinLocale=()=> 'pt-BR';
          window.api=async()=>{calls++;return {raijin_async_read:{state:'WAITING',retry_after_seconds:5}}};
          window.fire=ms=>{const [id,item]=[...timers.entries()].find(([_id,t])=>t.ms===ms);timers.delete(id);item.fn()};
        }''')
        page.add_script_tag(content=Path('app/static/console-panel-reads.js').read_text())
        page.evaluate('''() => {window.reader=RaijinPanelReads.create({path:'/test',target:'#panel',
          asyncPreparation:true,managedRead:true,render:()=>{}});reader.load()}''')
        page.wait_for_function('calls===1 && [...timers.values()].some(t=>t.ms===5000)')
        assert page.locator('[role=status]').count()==0
        page.evaluate('fire(5000)')
        page.wait_for_function('calls===2 && [...timers.values()].some(t=>t.ms===10000)')
        assert page.locator('[role=status]').count()==0
        page.evaluate('fire(120000)')
        assert 'demorando' in page.locator('[role=status]').inner_text()
        page.evaluate('fire(300000)')
        assert 'pendente' in page.locator('[role=status]').inner_text()
        assert page.locator('[data-panel-read-error]').count()==0
        page.evaluate('reader.reset()')
        browser.close()
