"""Execute the actual source submit handler with isolated DOM/API doubles."""
import json
from pathlib import Path

import pytest


def test_initial_source_region_help_describes_bucket_discovery():
    page = Path('app/static/index.html').read_text(encoding='utf-8')
    line = next(line for line in page.splitlines() if 'id="region"' in line)
    assert 'Descoberta no bucket AWS' in line
    assert 'A região é definida pela conexão AWS selecionada' not in line
    assert 'para outra região, cadastre outra conexão AWS' not in line
    connection_line = next(line for line in page.splitlines() if 'id="aws-connection" required' in line)
    assert 'cada região cadastrada define seu bucket de controle e tipo de acesso' in connection_line


@pytest.mark.parametrize('status', [
    'MISSING_REGION_PROFILE', 'REGION_VALIDATION_FAILED', 'BUCKET_REGION_UNKNOWN', 'READY',
])
def test_source_creation_requests_discovery_only_for_ready_region(status):
    quickjs = pytest.importorskip('quickjs')
    page = Path('app/static/index.html').read_text(encoding='utf-8')
    handler = next(line for line in page.splitlines()
                   if line.startswith("$('#source-form').addEventListener('submit'"))
    ctx = quickjs.Context()
    ctx.eval('''
      let handler, calls=[], notices=[], selectedSource='', editingSource='',
          editingSourceProjectMoveEligible=false, editingSourceProjectId='',
          sourceCreationProjectId='1', sourceCreationProjectName='', sourcePrefixesDraft=[],
          sourceMutationInFlight=false, sourceEditorLoad=null;
      const elems={}, form={reset(){},addEventListener(type,fn){handler=fn}};
      function $(id){
        if(id==='#source-form')return form;
        if(!elems[id])elems[id]={value:id==='#aws-connection'?'1':
          id==='#source-business-priority'?'999':id==='#name'?'test':
          id==='#bucket'?'bucket':id==='#dest'?'dest':'',
          checked:id==='#source-auto-discovery',selectedOptions:[{textContent:'project'}],textContent:''};
        return elems[id];
      }
      async function api(path,options){
        calls.push(path);
        if(path==='/api/sources')return {id:4,migration_project_id:1,aws_region_configuration:TEST_STATUS};
        if(path.endsWith('/discovery'))return {job_id:22};
        throw Error('unexpected '+path);
      }
      async function runSourceMutation(_msg,fn){return fn()}
      async function loadSources(){} async function selectSource(){} async function loadSummary(){}
      async function loadEvents(){} async function loadHealth(){} async function loadDiscoveryQueue(){}
      function setSourcePrefixes(){} function closeSourceModal(){} function say(msg){notices.push(msg)}
      function sayProjectMoveComplete(){}
    ''')
    ctx.set('TEST_STATUS', status)
    ctx.eval(handler)
    ctx.eval('''globalThis.finished=false; handler({preventDefault(){},currentTarget:form})
      .then(()=>{globalThis.finished=true}).catch(error=>{globalThis.failed=String(error);globalThis.finished=true});''')
    for _ in range(100):
        if not ctx.execute_pending_job():
            break
    assert ctx.eval('finished') is True
    assert ctx.eval('typeof failed') == 'undefined'
    result = json.loads(ctx.eval('JSON.stringify({calls,notices})'))
    assert ('/api/sources/4/discovery' in result['calls']) == (status == 'READY')
    if status != 'READY':
        assert any('Origem salva e bloqueada.' in notice for notice in result['notices'])
        assert any('Revalidar' in notice for notice in result['notices'])


def test_revalidation_failure_keeps_region_and_reenables_button():
    quickjs = pytest.importorskip('quickjs')
    page = Path('app/static/index.html').read_text(encoding='utf-8')
    function = page[page.index('function applyAwsConnectionRegion('):page.index('async function loadAwsConnections(', page.index('function applyAwsConnectionRegion('))]
    ctx = quickjs.Context()
    ctx.eval('''
      globalThis.window=globalThis; let notices=[]; let editingSource=1;
      let sources=[{id:1,aws_region:'us-east-1',aws_bucket_region:'us-east-1',
        aws_region_alignment:{ready:false,status:'MISSING_REGION_PROFILE'}}];
      function node(){return {children:[],dataset:{},before(){},closest(){return null},setAttribute(){},removeAttribute(){},
        append(...v){this.children.push(...v)},replaceChildren(...v){this.children=v},
        addEventListener(_name,fn){this.onclick=fn}}}
      const input=node(),info=node();
      function $(id){return id==='#region'?input:id==='#source-region-info'?info:null}
      globalThis.document={createElement:node,querySelector(){return null},getElementById(){return null}};
      globalThis.RaijinStatusLed={create(){return node()}};
      async function api(){throw Error('perfil ainda indisponível')}
      async function loadSources(){throw Error('não deve recarregar')}
      function say(message){notices.push(message)}
    ''')
    ctx.eval(function)
    ctx.eval('applyAwsConnectionRegion(sources[0]);info.children[2].onclick()')
    for _ in range(100):
        if not ctx.execute_pending_job(): break
    result = json.loads(ctx.eval('JSON.stringify({region:info.children[0].textContent,disabled:info.children[2].disabled,notices})'))
    assert result['region'] == 'us-east-1'
    assert result['disabled'] is False
    assert any('perfil ainda indisponível' in item for item in result['notices'])
