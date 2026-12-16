"""Exercise the real report renderer for repeated connection names."""
import json
from pathlib import Path

import pytest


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


def test_permission_retry_cancel_and_confirm_execute_real_handler():
    quickjs = pytest.importorskip('quickjs')
    page = Path('app/static/index.html').read_text(encoding='utf-8')
    handler = next(line for line in page.splitlines()
                   if "const retry=event.target.closest?.('[data-permission-retry]')" in line)
    ctx = quickjs.Context()
    ctx.eval('''
      let callback, confirmed=false, calls=[], prompts=[];
      const document={addEventListener(_name, handler){callback=handler}};
      const button={disabled:false,dataset:{retryScope:'CONNECTION',retryId:'2'}};
      const event={target:{closest:()=>button}};
      async function ask(message){prompts.push(message);return confirmed}
      function selected(){return 7}
      async function api(path,options){calls.push({path,headers:options.headers,body:JSON.parse(options.body)});return {}}
      function openAwsPermissionReport(){} function say(){}
    ''')
    ctx.eval(handler)
    ctx.eval('callback(event)')
    while ctx.execute_pending_job():
        pass
    assert ctx.eval('calls.length') == 0
    assert ctx.eval('button.disabled') is False
    assert 'todas as conexões e regiões elegíveis' in ctx.eval('prompts[0]')
    ctx.eval('confirmed=true;callback(event)')
    while ctx.execute_pending_job():
        pass
    assert json.loads(ctx.eval('JSON.stringify(calls)')) == [{
        'path': '/api/migration-projects/7/aws-permissions-report/retry',
        'headers': {'Content-Type': 'application/json'},
        'body': {'scope': 'CONNECTION', 'scope_id': 2},
    }]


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
