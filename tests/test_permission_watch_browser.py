"""Exercise permission monitoring without contacting AWS."""
import os

import pytest

from test_console_panel_reads_browser import page, script

pytestmark = pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER') != '1', reason='Opt-in Chromium')


def install(page):
    page.clock.install()
    script(page, 'console-panel-reads.js')
    script(page, 'permission-watch.js')
    page.evaluate("""()=>{
      document.body.innerHTML='<div id="project-aws-permissions-modal"><button>Testar</button></div>';
      window.streams=[]; window.results=[]; window.pending=[];
      window.EventSource=class extends EventTarget {
        constructor(path){super();this.path=path;streams.push(this)}
        close(){this.closed=true}
        send(data){this.dispatchEvent(new MessageEvent('probe',{data:JSON.stringify(data)}))}
      };
      window.api=(path,options)=>new Promise(resolve=>{
        calls.push(path);pending.push({resolve,signal:options.signal})
      });
      window.start=(id,stream=true)=>watchPermissionRead({
        owner:$('button'),path:'/status/'+id,current:()=>true,stream,
        receive:data=>{results.push(data);return data.done},unavailable:()=>{}
      });
    }""")


def test_healthy_stream_then_single_fallback_and_late_event(page):
    install(page)
    page.evaluate("() => { start(1); }")
    page.clock.fast_forward(30000)
    assert page.evaluate('calls.length') == 0
    page.evaluate('streams[0].send({done:false});streams[0].onerror();streams[0].send({done:true})')
    page.clock.fast_forward(20000)
    assert page.evaluate('calls') == ['/status/1']
    assert page.evaluate('results.length') == 1
    page.evaluate('pending[0].resolve({done:true})')
    page.clock.fast_forward(15000)
    assert page.evaluate('[streams[0].closed,results.length,calls.length]') == [True, 2, 1]


@pytest.mark.parametrize('leave', ["$('button').remove()", "$('#project-aws-permissions-modal').classList.add('hidden')",
    "document.dispatchEvent(new Event('raijin:project-changed'))"])
def test_two_slots_and_cancel_even_if_transport_ignores_abort(page, leave):
    install(page)
    page.evaluate('start(1,false);start(2,false);start(3,false)')
    page.clock.fast_forward(20000)
    assert page.evaluate('calls.length') == 2
    page.evaluate(leave)
    assert page.evaluate('pending.every(item=>item.signal.aborted)')
    page.evaluate('pending.forEach(item=>item.resolve({done:true}))')
    page.clock.fast_forward(30000)
    assert page.evaluate('[calls.length,results.length]') == [2, 0]


def test_hidden_tab_closes_stream_and_resumes_once(page):
    install(page)
    page.evaluate("""()=>{
      window.hide=hidden=>{Object.defineProperty(document,'hidden',{configurable:true,value:hidden});
        document.dispatchEvent(new Event('visibilitychange'))};
      start(1);hide(true);streams[0].send({done:true});
    }""")
    page.clock.fast_forward(30000)
    assert page.evaluate('[streams[0].closed,results.length,calls.length]') == [True, 0, 0]
    page.evaluate('hide(false);streams[1].send({done:true});hide(true);hide(false)')
    assert page.evaluate('[streams.length,streams[1].closed,results.length]') == [2, True, 1]
