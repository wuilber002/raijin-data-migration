"""Queue reads survive project navigation and stay explicitly global."""
import os
from pathlib import Path

import pytest

from test_console_panel_reads_browser import page, script

pytestmark = pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER') != '1', reason='Opt-in Chromium tests')


def test_global_read_survives_project_change_and_failed_refresh(page):
    script(page, 'console-panel-reads.js')
    page.evaluate('''() => {
      window.api=(path,options)=>new Promise((resolve,reject)=>calls.push({path,options,resolve,reject}));
      window.reader=RaijinPanelReads.create({path:'/api/deep-audits',target:'#test-panel',
        globalRead:true,asyncPreparation:true,managedRead:true,
        contextKey:()=>raijinLocale(),render:data=>$('#test-panel').textContent=data.value});
      window.first=reader.load();
    }''')
    page.wait_for_function('calls.length===1')
    assert page.evaluate('calls[0].options.globalRead') is True
    page.evaluate("async()=>{calls[0].resolve({value:'dados globais'});await first}")
    page.evaluate("raijinSelectedProjectId='3';document.dispatchEvent(new Event('raijin:project-changed'))")
    assert page.locator('#test-panel').inner_text() == 'dados globais'
    page.evaluate('()=>{window.refresh=reader.load({background:true})}')
    page.wait_for_function('calls.length===2')
    assert page.locator('#test-panel').inner_text() == 'dados globais'
    page.evaluate("async()=>{calls[1].reject(Error('falha'));await refresh}")
    assert page.locator('#test-panel').inner_text() == 'dados globais'
    assert page.locator('[data-panel-read-error]').count() == 1


def test_queue_global_publications_ignore_selected_project(page):
    script(page, 'console-publication-refresh.js')
    result = page.evaluate('''()=>{
      const ctx={view:'queue',projectId:2,sourceId:64};
      const event=id=>({kind:'CONSOLE_PROJECTION_PUBLISHED',family:'deep-audits',migration_project_id:id});
      return [RaijinPublicationRefresh.actions(event(null),ctx),RaijinPublicationRefresh.actions(event(2),ctx)];
    }''')
    assert result == [['audits'], []]


def test_global_path_does_not_affect_project_scoped_migration_reads(page):
    html = Path('app/static/index.html').read_text()
    declaration = html[html.index('const projectScopedReadPaths='):html.index('if(requestedProjectId&&')]
    page.add_script_tag(content=declaration)
    assert page.evaluate("projectScopedPath('/api/operations',{globalRead:true})") == '/api/operations'
    assert page.evaluate("projectScopedPath('/api/operations')") == '/api/operations?project_id=2'
