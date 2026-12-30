"""Five-minute display updates, restart isolation and localized clock states."""
import json
import os
from pathlib import Path

import pytest
from test_console_panel_reads_browser import page

pytestmark = pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER') != '1', reason='Opt-in Chromium tests')


@pytest.fixture
def clock_page(page):
    catalogs = {locale: json.loads(Path('app/static/locales/'+locale+'.json').read_text())
                for locale in ('en-US', 'pt-BR')}
    page.clock.install()
    page.evaluate(r'''catalogs=>{
      window.locale='en-US'; window.raijinLocale=()=>locale;
      window.t=(key, values={})=>String(catalogs[locale][key]||key).replace(/{{(\w+)}}/g,(_,k)=>values[k]??'');
      document.body.innerHTML='<div id="uptime"><b class="platform-health-value"></b></div>';
      window.web={seconds:3599,started_at:'2026-12-29T00:00:00Z',cause:'UNKNOWN'};
      window.host={available:true,process_uptimes:{protocol:1,boot_id:'first',
        observed_at:'first',age_seconds:0,valid_for_seconds:180,stale:false,items:[
          {id:'raikou_shin_worker',basis:'container',instance:'shin-1',started_at:'2026-12-29T00:00:00Z',state:'running',seconds:59},
          {id:'raikou_sei_worker',basis:'container',instance:'sei-1',started_at:'2026-12-29T00:00:00Z',state:'running',seconds:120},
          {id:'postgres_container',basis:'postgres',instance:'pg-1',state:'stopped',seconds:null}
        ]}};
      window.mount=()=>RaijinUptime.mount(document.querySelector('#uptime'),web,host);
      window.number=id=>document.querySelector('[data-process-uptime="'+id+'"] .status-uptime-time').textContent;
    }''', catalogs)
    page.add_script_tag(path='app/static/status-uptime.js')
    page.evaluate('mount()')
    return page


def test_duration_carries_through_years_and_rejects_missing_values(clock_page):
    assert clock_page.evaluate('''()=>[0,59,60,83,3599,3600,86400,31536000,31626062]
      .map(RaijinUptime.format)''') == [
        '<1m','<1m','1m','1m','59m','1h 0m','1d 0h 0m',
        '1y 0d 0h 0m','1y 1d 1h 1m']
    assert clock_page.evaluate('()=>[null,undefined,-1,NaN,Infinity].map(RaijinUptime.format)') == [None]*5


def test_tick_and_process_restart_only_reset_their_own_row(clock_page):
    page = clock_page
    page.clock.fast_forward(1000)
    assert page.evaluate('number("raikou_shin_worker")') == '<1m'
    assert page.evaluate('number("app_container")') == '59m'
    page.evaluate('''()=>{
      host.process_uptimes.observed_at='second';
      Object.assign(host.process_uptimes.items[0],{seconds:0,instance:'shin-2'});
      host.process_uptimes.items[1].seconds=121;
      mount();
    }''')
    assert page.evaluate('number("raikou_shin_worker")') == '<1m'
    assert page.evaluate('number("raikou_sei_worker")') == '2m'
    assert page.evaluate('number("app_container")') == '59m'
    page.clock.fast_forward(1000)
    assert page.evaluate('number("raikou_shin_worker")') == '<1m'


def test_stale_clocks_freeze_and_rerender_does_not_renew_old_api_sample(clock_page):
    page = clock_page
    page.clock.fast_forward(181000)
    before = page.evaluate('number("app_container")')
    assert before == '59m'
    assert page.locator('[data-process-uptime="app_container"]').get_attribute('data-uptime-stale') == 'true'
    page.evaluate('mount()')
    page.clock.fast_forward(10000)
    assert page.evaluate('number("app_container")') == before
    assert page.locator('[data-process-uptime="raikou_shin_worker"]').get_attribute('data-uptime-stale') == 'true'


def test_switch_locale_without_losing_elapsed_seconds_or_requesting_data(clock_page):
    page = clock_page
    calls = []
    page.on('request', lambda request: calls.append(request.url))
    page.clock.fast_forward(23000)
    before = page.evaluate('number("app_container")')
    page.evaluate("locale='pt-BR';mount()")
    assert page.evaluate('number("app_container")') == before
    assert page.locator('[data-process-uptime="app_container"] .status-uptime-label').inner_text() == 'Aplicação web'
    assert page.evaluate('number("postgres_container")') == 'Parado'
    page.evaluate("locale='en-US';mount()")
    assert page.evaluate('number("postgres_container")') == 'Stopped'
    assert page.evaluate('number("app_container")') == before
    assert not calls


def test_new_boot_does_not_revive_a_cached_api_clock(clock_page):
    page = clock_page
    page.clock.fast_forward(2000)
    page.evaluate("host.process_uptimes.boot_id='second';host.process_uptimes.observed_at='new-boot';mount()")
    assert page.evaluate('number("app_container")') == ''
    page.evaluate("web={seconds:0,started_at:'2026-12-29T02:00:00Z'};mount()")
    assert page.evaluate('number("app_container")') == '<1m'


def test_newer_web_container_restart_or_stop_overrules_an_old_api_point(clock_page):
    page = clock_page
    page.evaluate('''()=>{
      host.process_uptimes.items.push({id:'app_container',state:'running',basis:'container',
        instance:'new-container',started_at:'2026-12-29T03:00:00Z',seconds:4});
      host.process_uptimes.observed_at='2026-12-29T03:00:04Z';mount();
    }''')
    assert page.evaluate('number("app_container")') == '<1m'
    page.evaluate('''()=>{
      web={seconds:2,started_at:'2026-12-29T03:00:01Z',observed_at:'2026-12-29T03:00:03Z'};mount();
      Object.assign(host.process_uptimes.items.at(-1),{state:'stopped',seconds:null,instance:null});
      host.process_uptimes.observed_at='2026-12-29T03:00:05Z';mount();
    }''')
    assert page.evaluate('number("app_container")') == 'Stopped'


def test_refresh_at_five_minutes_even_with_frequent_observations(clock_page):
    page = clock_page
    previous = 0
    for elapsed in (100, 200, 299):
        page.clock.fast_forward((elapsed - previous)*1000)
        previous = elapsed
        page.evaluate('seconds=>{web.seconds=3599+seconds;mount()}', elapsed)
        assert page.evaluate('number("app_container")') == '59m'
    page.clock.fast_forward(1000)
    assert page.evaluate('number("app_container")') == '1h 4m'
