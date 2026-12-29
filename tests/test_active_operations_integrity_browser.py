"""Incomplete active-operation responses never become a false empty queue."""
import json
import os
from pathlib import Path

import pytest

pytestmark=pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER')!='1',reason='Opt-in Chromium tests')


@pytest.fixture
def page():
    playwright=pytest.importorskip('playwright.sync_api')
    with playwright.sync_playwright() as runner:
        browser=runner.chromium.launch(headless=True)
        page=browser.new_page()
        page.set_content('<div id="view-queue" class="active"><section><div id="active-operations">Initial</div></section></div>')
        page.evaluate('''()=>{
          window.raijinLocale=()=> 'pt-BR';window.duration=n=>`${n||0}s`;window.fmt=String;
          window.escape=value=>String(value??'');window.calls=[];
          window.data={items:[{id:407,kind:'TASK',stage:'Transferência',owner:'Raiju',
            source_name:'origem',wave_name:'wave',wave_id:118,next_action:'Acompanhar'}]};
          window.api=async path=>{calls.push(path);return path==='/api/active-operations'?data:
            {id:407,state:'RUNNING',kind:'TRANSFER_CONTINUOUS',source_name:'origem',wave_name:'wave',wave_id:118}};
        }''')
        for name in ('console-panel-reads.js','active-operations.js'):
            page.add_script_tag(content=Path('app/static',name).read_text())
        yield page
        browser.close()


@pytest.mark.parametrize('bad',[None,{}, {'items':None},{'items':'invalid'},
    {'items':[None]},{'items':[{'id':0,'kind':'TASK'}]},
    {'items':[{'id':4,'kind':'UNKNOWN'}]},{'items':[{'id':1,'kind':'TASK'}]*41}])
def test_invalid_refresh_preserves_known_operation_and_detail_then_recovers(page,bad):
    assert page.evaluate('refreshActiveOperations()')
    page.locator('[data-active-task="407"]').click()
    page.wait_for_function("document.querySelector('#active-operation-detail').textContent.includes('TRANSFER_CONTINUOUS')")
    page.evaluate('value=>window.data=value',bad)
    assert not page.evaluate('refreshActiveOperations()')
    assert page.locator('[data-active-task="407"]').count()==1
    assert 'TRANSFER_CONTINUOUS' in page.locator('#active-operation-detail').inner_text()
    assert 'dados anteriores preservados' in page.locator('[data-panel-read-error="#active-operations"]').inner_text()
    assert 'Nenhuma tarefa' not in page.locator('#active-operations').inner_text()
    page.evaluate('window.data={items:[]}')
    assert page.evaluate('refreshActiveOperations()')
    assert 'Nenhuma tarefa' in page.locator('#active-operations').inner_text()
    assert page.locator('[data-panel-read-error="#active-operations"]').count()==0


def test_invalid_first_response_does_not_claim_empty_queue(page):
    page.evaluate('window.data={}')
    assert not page.evaluate('refreshActiveOperations()')
    assert 'Nenhuma tarefa' not in page.locator('#active-operations').inner_text()
    assert 'Informações indisponíveis' in page.locator('[data-panel-read-error="#active-operations"]').inner_text()


def test_full_bounded_response_accepts_both_operation_kinds(page):
    page.evaluate('''()=>window.data={items:Array.from({length:40},(_,index)=>({
      id:index+1,kind:index<20?'TASK':'DISCOVERY',stage:'Teste',owner:'Raiju',
      source_name:'origem',next_action:'Acompanhar'
    }))}''')
    assert page.evaluate('refreshActiveOperations()')
    assert page.locator('[data-active-task]').count()==20
    assert page.locator('[data-active-discovery]').count()==20
    assert page.locator('[data-panel-read-error="#active-operations"]').count()==0


def test_language_switch_preserves_loaded_task_without_another_request(page):
    catalogs={locale:json.loads(Path(f'app/static/locales/{locale}.json').read_text()) for locale in ('en-US','pt-BR')}
    page.evaluate("""catalogs=>{
      window.locale='pt-BR';window.raijinLocale=()=>locale;
      window.t=(key,args={})=>(catalogs[locale][key]||key).replace(/{{([a-z]+)}}/gi,(_,name)=>args[name]??'');
      window.uiText=key=>catalogs[locale][key]||key;
      data.items[0].next_action='Acompanhar fila contínua';
    }""", catalogs)
    assert page.evaluate('refreshActiveOperations()')
    page.get_by_role('button',name='Tarefa #407').click()
    detail=page.locator('#active-operation-detail')
    detail.get_by_role('heading',name='Tarefa #407 · RUNNING').wait_for()
    before=page.evaluate('calls.length')
    page.evaluate("locale='en-US';document.dispatchEvent(new Event('raijin:language-changed'))")
    detail.get_by_role('heading',name='Task #407 · RUNNING').wait_for()
    assert 'Monitor the continuous queue' in page.locator('#active-operations').inner_text()
    assert 'Transfer' in page.locator('#active-operations').inner_text()
    page.evaluate("locale='pt-BR';document.dispatchEvent(new Event('raijin:language-changed'))")
    detail.get_by_role('heading',name='Tarefa #407 · RUNNING').wait_for()
    assert page.evaluate('calls.length')==before


def test_restore_check_is_not_a_transfer_or_retry(page):
    catalogs = {lang: json.loads(Path(f'app/static/locales/{lang}.json').read_text())
                for lang in ('en-US', 'pt-BR')}
    page.evaluate("""catalogs=>{
      window.lang='en-US';window.t=key=>catalogs[lang][key]||key;
      Object.assign(data.items[0],{task_kind:'POLL_RESTORE',owner:'Raikō::Sei'});
      window.api=async path=>{calls.push(path);return path==='/api/active-operations'?data:
        {id:407,state:'RUNNING',kind:'POLL_RESTORE',attempts:99,source_name:'source',wave_id:150}};
    }""", catalogs)
    assert page.evaluate('refreshActiveOperations()')
    page.locator('[data-active-task]').click()
    detail = page.locator('#active-operation-detail')
    page.wait_for_function("document.querySelector('#active-operation-detail').textContent.includes('Check cycles')")
    assert 'Checking S3, not starting a transfer' in page.locator('tbody').inner_text()
    assert 'Attempts' not in detail.inner_text()
    before = page.evaluate('calls.length')
    page.evaluate("lang='pt-BR';document.dispatchEvent(new Event('raijin:language-changed'))")
    assert 'sem iniciar cópia' in page.locator('tbody').inner_text()
    assert 'Ciclos de consulta: 99' in detail.inner_text()
    assert page.evaluate('calls.length') == before


def test_recreated_target_does_not_claim_previous_data_are_still_visible(page):
    page.evaluate('''()=>{
      window.currentValue='known';window.api=async()=>{if(currentValue==='failure')throw Error('offline');return currentValue};
      window.testReader=RaijinPanelReads.create({path:'/api/example',target:'#active-operations',
        visible:()=>true,render:value=>document.querySelector('#active-operations').textContent=value});
    }''')
    assert page.evaluate('testReader.load()')
    page.evaluate('''()=>{document.querySelector('#active-operations').outerHTML='<div id="active-operations">New panel</div>';
      currentValue='failure'}''')
    assert not page.evaluate('testReader.load()')
    note=page.locator('[data-panel-read-error="#active-operations"]').inner_text()
    assert 'Informações indisponíveis' in note and 'dados anteriores preservados' not in note
    assert page.locator('#active-operations').inner_text()=='New panel'
