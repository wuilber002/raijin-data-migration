"""Exercise the real catalog component with DOM and API doubles."""
import json
from pathlib import Path

import pytest


def test_catalog_component_is_available_before_inline_initialization():
    page = Path('app/static/index.html').read_text(encoding='utf-8')
    marker = '<script src="/static/aws-region-catalog.js"></script>'
    assert page.count(marker) == 1
    assert page.index(marker) < page.index('async function loadAwsConnections(')


@pytest.mark.parametrize('code, expected', [('ACCESS_DENIED', 'acesso à referência pública negado'),
    ('UNAVAILABLE', 'referência pública indisponível'), ('TIMEOUT', 'tempo de resposta esgotado')])
def test_failed_refresh_keeps_explained_reason_and_saved_regions(code, expected):
    quickjs = pytest.importorskip('quickjs')
    ctx = quickjs.Context()
    ctx.eval('''
      globalThis.window=globalThis; let failed=false;
      function element(tag){return {tag,children:[],listeners:{},isConnected:false,textContent:'',
        setAttribute(){},addEventListener(k,fn){this.listeners[k]=fn},
        append(...nodes){this.children.push(...nodes)},replaceChildren(...nodes){this.children=nodes}}}
      const anchor={before(node){globalThis.root=node;node.isConnected=true}};
      globalThis.document={createElement:element,querySelector(){return anchor},dispatchEvent(){}};
      globalThis.CustomEvent=function(type){this.type=type};
      globalThis.api=async (_path,options={})=>{
        if(options.method==='POST'){failed=true;throw Error('mensagem genérica')}
        return {regions:[{code:'us-east-1',name:'Norte'}],last_error_code:failed?CODE:null};
      };
    '''.replace('CODE', json.dumps(code)))
    ctx.eval(Path('app/static/aws-region-catalog.js').read_text(encoding='utf-8'))
    ctx.eval('RaijinAwsRegionCatalog.load()')
    while ctx.execute_pending_job(): pass
    ctx.eval('root.children[2].listeners.click()')
    while ctx.execute_pending_job(): pass
    assert expected in ctx.eval('root.children[5].textContent')
    assert ctx.eval('root.children[4].children.length') == 1


def test_conflicting_refresh_does_not_show_stale_failure_as_current():
    quickjs = pytest.importorskip('quickjs')
    ctx = quickjs.Context()
    ctx.eval('''
      globalThis.window=globalThis;
      function element(tag){return {tag,children:[],listeners:{},isConnected:false,textContent:'',
        setAttribute(){},addEventListener(k,fn){this.listeners[k]=fn},
        append(...nodes){this.children.push(...nodes)},replaceChildren(...nodes){this.children=nodes}}}
      const anchor={before(node){globalThis.root=node;node.isConnected=true}};
      globalThis.document={createElement:element,querySelector(){return anchor},dispatchEvent(){}};
      globalThis.CustomEvent=function(type){this.type=type};
      globalThis.api=async (_path,options={})=>{
        if(options.method==='POST'){let error=Error('Outra consulta atualizou o catálogo');error.status=409;throw error}
        return {regions:[{code:'us-east-1',name:'Norte'}],last_error_code:'TIMEOUT'};
      };
    ''')
    ctx.eval(Path('app/static/aws-region-catalog.js').read_text(encoding='utf-8'))
    ctx.eval('RaijinAwsRegionCatalog.load()')
    while ctx.execute_pending_job(): pass
    ctx.eval('root.children[2].listeners.click()')
    while ctx.execute_pending_job(): pass
    assert ctx.eval('root.children[5].textContent') == 'O catálogo foi atualizado por outra consulta. Atualize a lista.'


def test_catalog_counts_regions_and_preserves_previous_list_on_refresh_failure():
    quickjs = pytest.importorskip('quickjs')
    ctx = quickjs.Context()
    ctx.eval('''
      globalThis.window=globalThis;
      function element(tag){return {tag,children:[],listeners:{},attrs:{},isConnected:false,
        textContent:'',hidden:false,disabled:false,
        setAttribute(k,v){this.attrs[k]=v},addEventListener(k,fn){this.listeners[k]=fn},
        append(...nodes){this.children.push(...nodes)},replaceChildren(...nodes){this.children=nodes}}}
      const anchor={before(node){globalThis.root=node;node.isConnected=true}};
      globalThis.document={createElement:element,querySelector(s){return s==='#aws-connections'?anchor:null},
        dispatchEvent(){}};
      globalThis.CustomEvent=function(type){this.type=type};
      globalThis.api=async (path,options={})=>{
        if(options.method==='POST')throw Error('Falha na consulta');
        return {regions:Array.from({length:8},(_,i)=>({code:'reg-'+i,name:'Região '+i})),
          last_success_at:'2026-12-11T12:00:00Z'};
      };
    ''')
    ctx.eval(Path('app/static/aws-region-catalog.js').read_text(encoding='utf-8'))
    ctx.eval('RaijinAwsRegionCatalog.load()')
    for _ in range(100):
        if not ctx.execute_pending_job(): break
    before = json.loads(ctx.eval('''JSON.stringify({summary:root.children[3].textContent,
      rows:root.children[4].children.map(item=>item.textContent),hidden:root.children[4].hidden})'''))
    assert '8 regiões' in before['summary'] and 'Última consulta bem-sucedida' in before['summary']
    assert len(before['rows']) == 8 and before['rows'][0] == 'reg-0 — Região 0'
    assert before['hidden'] is False
    ctx.eval("root.children[2].listeners.click()")
    for _ in range(100):
        if not ctx.execute_pending_job(): break
    after = json.loads(ctx.eval('''JSON.stringify({summary:root.children[3].textContent,
      rows:root.children[4].children.map(item=>item.textContent),notice:root.children[5].textContent,
      disabled:root.children[2].disabled})'''))
    assert after['rows'] == before['rows'] and after['summary'] == before['summary']
    assert 'última lista válida foi preservada' in after['notice'] and after['disabled'] is False


def test_open_profile_shows_shell_before_loading_saved_catalog():
    quickjs = pytest.importorskip('quickjs')
    html = Path('app/static/index.html').read_text(encoding='utf-8')
    function = html[html.index('async function openAwsConnectionProfiles('):html.index('async function saveAwsConnectionRoles(')]
    ctx = quickjs.Context()
    ctx.eval('''
      globalThis.window=globalThis; let steps=[]; let awsConnectionProfileId=0,awsConnectionProfileController=null,awsConnectionProfileOpenSequence=0,awsConnectionRegionReadSequence=0,awsConnectionRegionEditSequence=0;
      globalThis.AbortController=class {constructor(){this.signal={aborted:false}} abort(){this.signal.aborted=true}};
      globalThis.document={querySelectorAll:()=>[],createElement:tag=>({tag})};
      const awsConnections=[{id:1,label:'test'}];
      const elements={}; function $(s){return elements[s] ||= {replaceChildren(){},querySelectorAll(){return []}}};
      function escape(x){return x} function saveAwsConnectionRoles(){}
      async function api(){return {}};
      globalThis.RaijinAwsRegionCatalog={async load(){steps.push('catalog')}};
      async function renderAwsConnectionRegions(){steps.push('form')};
      function renderAwsConnectionRegionForm(){steps.push('choices')};
      function openModal(){steps.push('modal')} function say(){throw Error('unexpected failure')};
    ''')
    ctx.eval(function)
    ctx.eval('openAwsConnectionProfiles(1)')
    for _ in range(100):
        if not ctx.execute_pending_job(): break
    assert json.loads(ctx.eval('JSON.stringify(steps)')) == ['modal', 'catalog', 'form', 'choices']


@pytest.mark.parametrize('fails', [False, True])
def test_load_waits_for_inflight_refresh_before_exposing_catalog(fails):
    quickjs = pytest.importorskip('quickjs')
    ctx = quickjs.Context()
    ctx.eval('''
      globalThis.window=globalThis;
      function element(tag){return {tag,children:[],listeners:{},isConnected:false,
        setAttribute(){},addEventListener(k,fn){this.listeners[k]=fn},
        append(...nodes){this.children.push(...nodes)},replaceChildren(...nodes){this.children=nodes}}}
      const anchor={before(node){globalThis.root=node;node.isConnected=true}};
      globalThis.document={createElement:element,querySelector(){return anchor},dispatchEvent(){}};
      globalThis.CustomEvent=function(type){this.type=type};
      let resolveRefresh, rejectRefresh; let observed='pending';
      globalThis.api=(path,options={})=> options.method==='POST'
        ? new Promise((resolve,reject)=>{resolveRefresh=resolve;rejectRefresh=reject})
        : Promise.resolve({regions:[{code:'sa-east-1',name:'Salva'}]});
    ''')
    ctx.eval(Path('app/static/aws-region-catalog.js').read_text(encoding='utf-8'))
    ctx.eval('RaijinAwsRegionCatalog.load()')
    while ctx.execute_pending_job(): pass
    ctx.eval('root.children[2].listeners.click(); RaijinAwsRegionCatalog.load().then(()=>{observed=RaijinAwsRegionCatalog.get().regions[0].code})')
    while ctx.execute_pending_job(): pass
    assert ctx.eval('observed') == 'pending'
    if fails:
        ctx.eval("rejectRefresh(Error('falha de rede'))")
    else:
        ctx.eval("resolveRefresh({regions:[{code:'us-east-1',name:'Norte'}]})")
    while ctx.execute_pending_job(): pass
    assert ctx.eval('observed') == ('sa-east-1' if fails else 'us-east-1')
