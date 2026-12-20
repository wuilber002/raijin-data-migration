"""Exercise the real report renderer for repeated connection names."""
import json
from pathlib import Path

import pytest


def test_operational_certification_stream_is_scoped_and_closed_with_modal():
    quickjs = pytest.importorskip('quickjs')
    page = Path('app/static/index.html').read_text(encoding='utf-8')
    start = page.index('    const operationalCertificationStreams=new Set();')
    end = page.index("    document.addEventListener('click',async event=>{\n      const button=event.target.closest?.('[data-probe-batch-source]')", start)
    ctx = quickjs.Context()
    ctx.eval('''
      let streams=[], observer, hidden=false;
      const status={isConnected:true,textContent:''};
      const heading={nextElementSibling:{querySelector(){return status}}};
      const content={querySelectorAll(){return [heading]}};
      const modal={classList:{contains(){return hidden}}};
      function $(selector){return selector.includes('content')?content:modal}
      function selected(){return 7}
      let openAwsPermissionReport=()=>{};
      class EventSource {constructor(url){this.url=url;this.events={};this.closed=false;streams.push(this)}
        addEventListener(name,callback){this.events[name]=callback} close(){this.closed=true}}
      const window={EventSource},document={body:{}};
      class MutationObserver {constructor(callback){observer=callback}observe(){}}
    ''')
    ctx.eval(page[start:end])
    ctx.eval("openAwsPermissionReport({project_id:7,connections:[{checks:[],restore_test:{existing_wave_id:42}}]})")
    assert ctx.eval('streams[0].url') == '/api/migration-projects/7/aws-operational-certifications/42/stream'
    ctx.eval('streams[0].events.certification({data:JSON.stringify({status:"RESTORE_REQUESTED",certified:false,terminal:false})})')
    assert ctx.eval('status.textContent') == 'RESTORE REQUESTED'
    ctx.eval('streams[0].events.certification({data:JSON.stringify({status:"RESTORING",certified:true,terminal:true})})')
    assert ctx.eval('status.textContent') == 'CERTIFICAÇÃO COMPROVADA'
    assert ctx.eval('streams[0].closed') is True
    ctx.eval("openAwsPermissionReport({project_id:7,connections:[{checks:[],restore_test:{existing_wave_id:44}}]})")
    ctx.eval('streams[1].events.certification({data:JSON.stringify({status:"COMPLETED",evidence_recorded:true,certified:false,terminal:true})})')
    assert ctx.eval('status.textContent') == 'EVIDÊNCIA DE CONTEXTO NÃO CONFIRMADO'
    ctx.eval("openAwsPermissionReport({project_id:7,connections:[{checks:[],restore_test:{existing_wave_id:43}}]});hidden=true;observer()")
    assert ctx.eval('streams[2].closed') is True


def test_permission_check_without_evidence_never_claims_unknown_was_authorized():
    quickjs = pytest.importorskip('quickjs')
    page = Path('app/static/index.html').read_text(encoding='utf-8')
    markup = next(line for line in page.splitlines() if line.strip().startswith('function awsPermissionCheckMarkup(check)'))
    ctx = quickjs.Context()
    ctx.eval('function escape(v){return String(v)} function awsPermissionHelp(){return ""}')
    ctx.eval(markup)
    for status in ('UNKNOWN', 'FAILED', 'UNVERIFIABLE'):
        html = ctx.eval(f'awsPermissionCheckMarkup({{status:"{status}"}})')
        assert 'Sem confirmação' in html and 'Autorizado' not in html
    assert 'Autorizado' in ctx.eval('awsPermissionCheckMarkup({status:"PASSED"})')
    simulated = ctx.eval('awsPermissionCheckMarkup({status:"UNKNOWN",probe_metadata:{method:"SIMULATED",may_cost:true,effect:"READ"}})')
    assert 'Simulação IAM' in simulated and 'Pode gerar custo' in simulated
    assert 'Teste real' not in simulated


def test_permission_retry_executes_only_requested_probe():
    quickjs = pytest.importorskip('quickjs')
    page = Path('app/static/index.html').read_text(encoding='utf-8')
    start = page.index("    document.addEventListener('click',async event=>{\n      const button=event.target.closest?.('[data-permission-retry]')")
    end = page.index('    });', start) + len('    });')
    handler = page[start:end]
    ctx = quickjs.Context()
    ctx.eval('''
      let callback, calls=[];
      const document={addEventListener(_name, handler){callback=handler}};
      const evidence={textContent:''}, cell={previousElementSibling:evidence},row={lastElementChild:{}};
      const button={disabled:false,dataset:{retryScope:'SOURCE',retryId:'2',permission:'s3:ListBucket',capability:'Discovery remoto (prefixo data/)'},closest(name){return name==='td'?cell:row}};
      const event={target:{closest:()=>button}};
      function selected(){return 7}
      function watchPermissionRead({path,receive}){return api(path).then(receive)}
      async function api(path,options){calls.push({path,body:options?JSON.parse(options.body):null});return options?{id:'job1'}:{state:'COMPLETED',updated_at:'2026-12-16T00:00:00Z',result:{checks:[{status:'PASSED'}]}}}
      function say(){} function raijinLocale(){return 'pt-BR'}
      const window={};function setInterval(){return 1}function clearInterval(){}
    ''')
    ctx.eval(handler)
    ctx.eval('callback(event)')
    while ctx.execute_pending_job():
        pass
    assert json.loads(ctx.eval('JSON.stringify(calls)')) == [{
        'path': '/api/migration-projects/7/aws-permission-probes',
        'body': {'source_id': 2, 'scope': 'SOURCE', 'permission': 's3:ListBucket', 'prefix': 'data/', 'confirmed': False},
    }, {'path': '/api/migration-projects/7/aws-permission-probes/job1', 'body': None}]
    assert ctx.eval('button.disabled') is False


def test_individual_real_put_requests_confirmation_and_never_creates_a_batch():
    quickjs = pytest.importorskip('quickjs')
    page = Path('app/static/index.html').read_text(encoding='utf-8')
    start = page.index("    document.addEventListener('click',async event=>{\n      const button=event.target.closest?.('[data-permission-retry]')")
    end = page.index('    });', start) + len('    });')
    ctx = quickjs.Context()
    ctx.eval('''let callback,calls=[],approved=false,question='';
      const document={addEventListener(_name,handler){callback=handler}};
      const evidence={textContent:''},cell={previousElementSibling:evidence},row={lastElementChild:{}};
      const button={disabled:false,dataset:{retryScope:'CONNECTION',probeSourceId:'2',permission:'s3:PutObject'},closest(name){return name==='td'?cell:row}};
      const event={target:{closest:()=>button}};function selected(){return 7}
      async function ask(text){question=text;return approved}
      function watchPermissionRead({path,receive}){return api(path).then(receive)}
      async function api(path,options){calls.push({path,body:options?JSON.parse(options.body):null});return options?{id:'job1'}:{state:'COMPLETED',updated_at:'2026-12-16T00:00:00Z',result:{checks:[{permission:'s3:PutObject',status:'PASSED'}]}}}
      function say(){}function raijinLocale(){return 'pt-BR'}const window={};function setInterval(){return 1}function clearInterval(){}''')
    ctx.eval(page[start:end]); ctx.eval('callback(event)')
    while ctx.execute_pending_job(): pass
    assert ctx.eval('calls.length') == 0
    assert 'mantido no bucket de controle' in ctx.eval('question')
    ctx.eval('approved=true;callback(event)')
    while ctx.execute_pending_job(): pass
    calls = json.loads(ctx.eval('JSON.stringify(calls)'))
    assert calls[0]['body']['permission'] == 's3:PutObject' and calls[0]['body']['confirmed'] is True
    assert all('/aws-permission-batches' not in call['path'] and '/restore-permission-test' not in call['path'] for call in calls)


@pytest.mark.parametrize('report_status', ['missing', 'changed', 'unverified', 'current'])
def test_current_report_uses_preview_when_snapshot_is_unavailable_or_outdated(report_status):
    quickjs = pytest.importorskip('quickjs')
    page = Path('app/static/index.html').read_text(encoding='utf-8')
    start = page.index('    let permissionReportFlight=null;')
    end = page.index("    document.addEventListener('click',async event=>{const button=event.target.closest?.('[data-connection-restore-test]')", start)
    ctx = quickjs.Context()
    ctx.eval('''let calls=[], value=null;const status=%s;
      const document={addEventListener(){}};class AbortController{constructor(){this.signal={aborted:false}}abort(){this.signal.aborted=true}}
      function selected(){return 7}
      async function api(path){calls.push(path);if(path.endsWith('/aws-permissions-preview'))return {preview:true};
        if(status==='missing')throw {status:404};
        return {scope_changed_since_validation:status==='changed'?true:status==='unverified'?null:false};}
      const window={RaijinPanelReads:{fetchLong:api}};''' % json.dumps(report_status))
    ctx.eval(page[start:end])
    ctx.eval('loadCurrentAwsPermissionReport(7).then(v=>{value=v})')
    while ctx.execute_pending_job():
        pass
    assert ctx.eval('calls.length') == (1 if report_status == 'current' else 2)
    assert ctx.eval('Boolean(value.preview)') == (report_status != 'current')


def test_certification_does_not_claim_creation_failed_when_refresh_fails():
    quickjs = pytest.importorskip('quickjs')
    page = Path('app/static/index.html').read_text(encoding='utf-8')
    handler = next(line for line in page.splitlines()
        if "const button=event.target.closest?.('[data-connection-restore-test]')" in line)
    ctx = quickjs.Context()
    ctx.eval('''let callback, messages=[];const document={addEventListener(_event,fn){callback=fn}};
      const button={dataset:{sourceId:'2'},disabled:false},event={target:{closest:()=>button}};
      async function ask(){return true}function selected(){return 7}function fmt(v){return String(v)}
      async function api(){return {wave_id:42,reused:false}} async function loadCurrentAwsPermissionReport(){throw Error('offline')}
      function openAwsPermissionReport(){} function say(message){messages.push(message)} async function refreshMigration(){}''')
    ctx.eval(handler)
    ctx.eval('callback(event)')
    while ctx.execute_pending_job():
        pass
    messages = json.loads(ctx.eval('JSON.stringify(messages)'))
    assert any('42' in message and 'não pôde ser atualizado' in message for message in messages)
    assert any('enfileirada' in message for message in messages)
    assert all(not message.startswith('Certificação operacional:') for message in messages)


def test_new_certification_sends_explicit_confirmation_only_after_approval():
    quickjs = pytest.importorskip('quickjs')
    page = Path('app/static/index.html').read_text(encoding='utf-8')
    handler = next(line for line in page.splitlines()
        if "const button=event.target.closest?.('[data-connection-restore-test]')" in line)
    ctx = quickjs.Context()
    ctx.eval('''let callback, calls=[], approved=false, question='';
      const document={addEventListener(_event,fn){callback=fn}};
      const button={dataset:{sourceId:'2',newAttempt:'true'},disabled:false},event={target:{closest:()=>button}};
      async function ask(text){question=text;return approved} function selected(){return 7}function fmt(v){return String(v)}
      async function api(path,options){calls.push({path,body:JSON.parse(options.body)});return {wave_id:42,reused:false}}
      async function loadCurrentAwsPermissionReport(){return {}}function openAwsPermissionReport(){} function say(){} async function refreshMigration(){}''')
    ctx.eval(handler)
    ctx.eval('callback(event)')
    while ctx.execute_pending_job():
        pass
    assert ctx.eval('calls.length') == 0
    assert 'nova certificação' in ctx.eval('question')
    ctx.eval('approved=true;callback(event)')
    while ctx.execute_pending_job():
        pass
    assert json.loads(ctx.eval('JSON.stringify(calls[0].body)')) == {
        'confirmed': True, 'new_attempt': True, 'restore_tier': 'BULK', 'restore_days': 3}


def test_individual_mutating_action_warns_that_certification_is_coupled():
    quickjs = pytest.importorskip('quickjs')
    page = Path('app/static/index.html').read_text(encoding='utf-8')
    handler = next(line for line in page.splitlines()
        if "const button=event.target.closest?.('[data-connection-restore-test]')" in line)
    ctx = quickjs.Context()
    ctx.eval('''let callback, question='',calls=0;
      const document={addEventListener(_event,fn){callback=fn}};
      const button={dataset:{sourceId:'2',requestedPermission:'s3:PutObject'},disabled:false},event={target:{closest:()=>button}};
      async function ask(text){question=text;return false}function selected(){return 7}function fmt(v){return String(v)}
      async function api(){calls++} async function loadCurrentAwsPermissionReport(){}function openAwsPermissionReport(){} function say(){} async function refreshMigration(){}''')
    ctx.eval(handler)
    ctx.eval('callback(event)')
    while ctx.execute_pending_job():
        pass
    assert 's3:PutObject não será isolado' in ctx.eval('question')
    assert 'PutObject, CreateJob e PassRole em conjunto' in ctx.eval('question')
    assert ctx.eval('calls') == 0
    assert ctx.eval('button.dataset.requestedPermission === undefined')


def test_permission_report_keeps_regional_controls_on_their_own_headings():
    quickjs = pytest.importorskip('quickjs')
    page = Path('app/static/index.html').read_text(encoding='utf-8')
    base = next(line for line in page.splitlines() if line.strip().startswith('function openAwsPermissionReport(report)'))
    controls = next(line for line in page.splitlines() if line.strip().startswith('const openAwsPermissionReportBase='))
    ctx = quickjs.Context()
    ctx.eval(r'''
      const headings=[], content={_html:'', querySelectorAll(selector){return selector==='h3'?headings:[]}};
      Object.defineProperty(content,'innerHTML',{get(){return this._html},set(value){
        this._html=value; headings.length=0;
        const re=/<h3 data-permission-connection-index="(\d+)">([\s\S]*?)<\/h3>/g;
        let match;while((match=re.exec(value))!==null){headings.push({dataset:{permissionConnectionIndex:match[1]},
          textContent:match[2],children:[],append(child){this.children.push(child)}})}
      }});
      const download={}, modal={};
      function $(selector){if(selector==='#project-aws-permissions-modal')return modal;
        if(selector==='#project-aws-permissions-content')return content;
        if(selector==='#project-aws-permissions-download')return download;throw Error(selector)}
      const document={createElement(){return {innerHTML:'',className:''}}};
      function escape(value){return String(value)} function fmt(value){return String(value)}
      function openModal(){} function closeModal(){} function awsPermissionCheckMarkup(){return ''}
    ''')
    ctx.eval(base)
    ctx.eval(controls)
    result = json.loads(ctx.eval('''JSON.stringify((()=>{
      openAwsPermissionReport({connections:[
        {connection_label:'Varstation',region:'us-east-1',checks:[],restore_test:{eligible:true,source_id:11}},
        {connection_label:'Varstation',region:'sa-east-1',checks:[],restore_test:{eligible:true,source_id:22}}
      ],sources:[],counts:{}});
      return headings.map(h=>({heading:h.textContent,controls:h.children.map(c=>c.innerHTML)}));
    })())'''))
    assert len(result) == 2
    assert 'us-east-1' in result[0]['heading'] and 'sa-east-1' in result[1]['heading']
    assert len(result[0]['controls']) == len(result[1]['controls']) == 1
    assert 'data-source-id="11"' in result[0]['controls'][0]
    assert 'data-source-id="22"' in result[1]['controls'][0]
