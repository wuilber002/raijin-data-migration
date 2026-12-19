"""Totals preparation must not evict unrelated views' read caches."""
import os
from pathlib import Path

import pytest

pytestmark = pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER') != '1', reason='Opt-in Chromium tests')


@pytest.mark.parametrize('status', [200, 429])
def test_totals_only_invalidates_its_configuration(status):
    playwright = pytest.importorskip('playwright.sync_api')
    shell = Path('app/static/index.html').read_text()
    with playwright.sync_playwright() as runner:
        browser = runner.chromium.launch(headless=True)
        page = browser.new_page()
        def serve(route):
            if route.request.url.endswith('/'):
                return route.fulfill(content_type='text/html', body='<main></main>')
            return route.fulfill(status=status, content_type='application/json', body='{}')
        page.route('http://raijin.test/**', serve)
        page.goto('http://raijin.test/')
        page.evaluate('''() => {
          window.apiReadCache=new Map();window.apiConditionalCache=new Map();window.API_READ_CACHE_MS=5000;
          window.API_READ_TIMEOUT_MS=30000;window.sourceCatalogRevision=0;
          window.projectScopedPath=p=>p;window.showProjectionReadInfo=()=>{};window.consoleAuthenticationRequired=()=>false;
          window.consoleCsrfToken=()=> 'csrf';window.apiErrorMessage=value=>String(value);
        }''')
        page.add_script_tag(content=shell[shell.index('async function api('):shell.index('const consolePresenceStorageKey=')])
        result = page.evaluate('''async()=>{
          const keys=['/api/sources/7/wave-configurations?before_id=4',
            '/api/sources/7/wave-configurations/3', '/api/sources/7/wave-configurations/30',
            '/api/sources/8/wave-configurations', '/api/operations'];
          keys.forEach(key=>apiReadCache.set(key,{pending:false}));
          try{await api('/api/sources/7/wave-configurations/3/data-totals?managed_read=true',{method:'POST'});}catch(_error){}
          const afterTotals=[...apiReadCache.keys()];
          try{await api('/api/sources/7/wave-configurations/3',{method:'DELETE'});}catch(_error){}
          return {afterTotals,afterMutation:[...apiReadCache.keys()]};
        }''')
        assert result['afterTotals'] == ['/api/sources/7/wave-configurations/30',
                                         '/api/sources/8/wave-configurations', '/api/operations']
        assert result['afterMutation'] == []
        browser.close()


def test_unrelated_inflight_read_is_reused():
    playwright = pytest.importorskip('playwright.sync_api')
    shell = Path('app/static/index.html').read_text()
    with playwright.sync_playwright() as runner:
        browser = runner.chromium.launch(headless=True)
        page = browser.new_page()
        page.route('http://raijin.test/**', lambda route: route.fulfill(content_type='text/html', body='<main></main>'))
        page.goto('http://raijin.test/')
        page.evaluate('''() => {
          window.apiReadCache=new Map();window.apiConditionalCache=new Map();window.API_READ_CACHE_MS=5000;
          window.API_READ_TIMEOUT_MS=30000;window.sourceCatalogRevision=0;
          window.projectScopedPath=p=>p;window.showProjectionReadInfo=()=>{};window.consoleAuthenticationRequired=()=>false;
          window.consoleCsrfToken=()=> 'csrf';window.apiErrorMessage=value=>String(value);
          window.network=[];window.finishOperations=null;
          window.fetch=(path, options)=>{
            network.push({path,method:options.method||'GET'});
            if(path==='/api/operations')return new Promise(resolve=>{
              finishOperations=()=>resolve(new Response(JSON.stringify({items:[1]}),{status:200,headers:{'Content-Type':'application/json'}}));
            });
            return Promise.resolve(new Response('{}',{status:200,headers:{'Content-Type':'application/json'}}));
          };
        }''')
        page.add_script_tag(content=shell[shell.index('async function api('):shell.index('const consolePresenceStorageKey=')])
        result = page.evaluate('''async()=>{
          const first=api('/api/operations');
          await api('/api/sources/7/wave-configurations/3/data-totals?managed_read=true',{method:'POST'});
          const second=api('/api/operations');
          const pending=network.filter(entry=>entry.path==='/api/operations').length;
          finishOperations();
          const values=await Promise.all([first,second]);
          return {pending,values,requests:network.length};
        }''')
        assert result == {'pending': 1, 'values': [{'items': [1]}, {'items': [1]}], 'requests': 2}
        browser.close()
