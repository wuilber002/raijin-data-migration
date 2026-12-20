from pathlib import Path
import json

import pytest


def test_shared_led_is_loaded_before_consumers_and_used_consistently():
    page = Path('app/static/index.html').read_text()
    report = Path('app/static/executive-report-configurations.js').read_text()
    css = Path('app/static/status-led.css').read_text()
    assert page.index('/static/status-led.js') < page.index('function applyAwsConnectionRegion')
    assert page.index('/static/status-led.js') < page.index('/static/executive-report-configurations.js')
    assert '/static/status-led.css' in page
    assert 'window.RaijinStatusLed.create' in page and 'window.RaijinStatusLed.create' in report
    assert all(f'data-state="{state}"' in css for state in ('success', 'error', 'warning', 'muted', 'off'))
    assert '.console-sync-indicator::before' not in page


def test_led_component_states_and_accessibility_with_javascript_engine():
    quickjs = pytest.importorskip('quickjs')
    ctx = quickjs.Context()
    ctx.eval('''
      globalThis.window = globalThis;
      globalThis.document = {createElement: () => ({
        classList: {add: () => {}}, dataset: {}, attrs: {},
        style: {values:{},setProperty(k,v) {this.values[k]=v},removeProperty(k) {delete this.values[k]}},
        setAttribute(k,v) { this.attrs[k]=v }, removeAttribute(k) { delete this.attrs[k] }
      })};
    ''')
    ctx.eval(Path('app/static/status-led.js').read_text())
    result = json.loads(ctx.eval('''JSON.stringify((() => {
      const led = RaijinStatusLed.create({state:'error',label:'Bloqueado'});
      const before = {state:led.dataset.state, role:led.attrs.role, label:led.attrs['aria-label']};
      RaijinStatusLed.update(led,{state:'muted',decorative:true});
      let rejected = false; try { RaijinStatusLed.create({state:'wrong',label:'x'}) } catch (_) { rejected = true }
      let noLabel = false; try { RaijinStatusLed.create({state:'success'}) } catch (_) { noLabel = true }
      return {before, after:led.attrs, state:led.dataset.state, rejected, noLabel};
    })())'''))
    assert result['before'] == {'state': 'error', 'role': 'img', 'label': 'Bloqueado'}
    assert result['state'] == 'muted' and result['after'] == {'aria-hidden': 'true'}
    assert result['rejected'] and result['noLabel']


def test_custom_colors_and_tooltips_follow_state_and_reset():
    quickjs = pytest.importorskip('quickjs')
    ctx = quickjs.Context()
    ctx.eval('''globalThis.window=globalThis; globalThis.document={createElement:()=>({
      classList:{add:()=>{}},dataset:{},attrs:{},
      style:{values:{},setProperty(k,v){this.values[k]=v},removeProperty(k){delete this.values[k]}},
      setAttribute(k,v){this.attrs[k]=v},removeAttribute(k){delete this.attrs[k]}
    })};''')
    ctx.eval(Path('app/static/status-led.js').read_text())
    result = json.loads(ctx.eval('''JSON.stringify((()=>{
      const colors={waiting:'#123456',success:'rebeccapurple'},labels={waiting:'Aguardando',success:'Pronto'};
      const led=RaijinStatusLed.create({state:'waiting',colors,labels});
      const a={color:led.style.values['--raijin-led-color'],popup:led.title,label:led.attrs['aria-label']};
      RaijinStatusLed.update(led,{state:'success',colors,labels,tooltip:'Concluído'});
      const b={color:led.style.values['--raijin-led-color'],popup:led.title,label:led.attrs['aria-label']};
      RaijinStatusLed.update(led,{state:'error',label:'Falhou'});
      return {a,b,cleared:!('--raijin-led-color' in led.style.values),popup:led.title};
    })())'''))
    assert result['a'] == {'color': '#123456', 'popup': 'Aguardando', 'label': 'Aguardando'}
    assert result['b'] == {'color': 'rebeccapurple', 'popup': 'Concluído', 'label': 'Pronto'}
    assert result['cleared'] and result['popup'] == 'Falhou'


def test_source_led_distinguishes_failed_detection_in_javascript_engine():
    quickjs = pytest.importorskip('quickjs')
    ctx = quickjs.Context()
    ctx.eval('''
      globalThis.window=globalThis;
      function element(){return {children:[],attrs:{},dataset:{},style:{setProperty(){},removeProperty(){}},
        classList:{add(){}},setAttribute(k,v){this.attrs[k]=v},removeAttribute(k){delete this.attrs[k]},
        append(...children){this.children.push(...children)},replaceChildren(){this.children=[]},
        addEventListener(){},closest(){return null},before(item){globalThis.info=item}}}
      globalThis.document={createElement:element,querySelector(){return null},getElementById(){return null}};
      globalThis.input=element();globalThis.input.value='';
      globalThis.$=selector=>selector==='#region'?input:selector==='#source-region-info'?globalThis.info:null;
    ''')
    ctx.eval(Path('app/static/status-led.js').read_text())
    page = Path('app/static/index.html').read_text()
    ctx.eval(page[page.index('function applyAwsConnectionRegion('):page.index('async function loadAwsConnections(')])
    result = json.loads(ctx.eval('''JSON.stringify((()=>{
      applyAwsConnectionRegion({id:1,aws_region:'',aws_bucket_region:null,aws_region_detection_failed:true,
        aws_region_alignment:{status:'BUCKET_REGION_UNKNOWN',ready:false}});
      return {state:info.children[1].dataset.state,label:info.children[1].attrs['aria-label'],
        button:info.children[2].textContent};
    })())'''))
    assert result['state'] == 'error' and 'Falha ao determinar' in result['label']
    assert result['button'] == 'Revalidar'


def test_source_led_explains_access_failure_and_missing_profile_separately():
    quickjs = pytest.importorskip('quickjs')
    ctx = quickjs.Context()
    ctx.eval('''
      globalThis.window=globalThis;
      function element(){return {children:[],attrs:{},dataset:{},style:{setProperty(){},removeProperty(){}},
        classList:{add(){}},setAttribute(k,v){this.attrs[k]=v},removeAttribute(k){delete this.attrs[k]},
        append(...children){this.children.push(...children)},replaceChildren(){this.children=[]},
        addEventListener(){},closest(){return null},before(item){globalThis.info=item}}}
      globalThis.document={createElement:element,querySelector(){return null},getElementById(){return null}};
      globalThis.input=element();
      globalThis.$=selector=>selector==='#region'?input:selector==='#source-region-info'?globalThis.info:null;
    ''')
    ctx.eval(Path('app/static/status-led.js').read_text())
    page = Path('app/static/index.html').read_text()
    ctx.eval(page[page.index('function applyAwsConnectionRegion('):page.index('async function loadAwsConnections(')])
    result = json.loads(ctx.eval('''JSON.stringify((()=>{
      const source={id:1,aws_region:'us-east-1',aws_bucket_region:'us-east-1',
        aws_region_alignment:{status:'MISSING_REGION_PROFILE',ready:false}};
      applyAwsConnectionRegion({...source,aws_region_access_validation_failed:true});
      const access={state:info.children[1].dataset.state,label:info.children[1].attrs['aria-label'],
        button:info.children[2].textContent};
      applyAwsConnectionRegion({...source,aws_region_access_validation_failed:false});
      return {access,missing:info.children[1].attrs['aria-label']};
    })())'''))
    assert result['access']['state'] == 'error'
    assert 'Falha ao validar acesso ou rota' in result['access']['label']
    assert result['access']['button'] == 'Revalidar'
    assert 'não cadastrada' in result['missing']


def test_led_accessibility_and_invalid_state_in_browser():
    playwright = pytest.importorskip('playwright.sync_api')
    with playwright.sync_playwright() as runner:
        try:
            browser = runner.chromium.launch(headless=True)
        except playwright.Error:
            pytest.skip('Chromium indisponível')
        page = browser.new_page()
        page.set_content('<main></main>')
        page.add_script_tag(content=Path('app/static/status-led.js').read_text())
        page.evaluate("document.querySelector('main').append(RaijinStatusLed.create({state:'error',label:'Não disponível'}))")
        led = page.locator('.raijin-status-led')
        assert led.get_attribute('role') == 'img'
        assert led.get_attribute('aria-label') == 'Não disponível'
        page.evaluate("RaijinStatusLed.update(document.querySelector('.raijin-status-led'),{state:'muted',decorative:true})")
        assert led.get_attribute('aria-hidden') == 'true'
        assert led.get_attribute('aria-label') is None
        assert page.evaluate("() => {try {RaijinStatusLed.create({state:'invalid',label:'x'});return false}catch(e){return true}}")
        browser.close()


def test_led_custom_color_and_popup_follow_state_in_browser():
    playwright = pytest.importorskip('playwright.sync_api')
    with playwright.sync_playwright() as runner:
        try:
            browser = runner.chromium.launch(headless=True)
        except playwright.Error:
            pytest.skip('Chromium indisponível')
        page = browser.new_page()
        page.set_content('<main></main>')
        page.add_style_tag(content=Path('app/static/status-led.css').read_text())
        page.add_script_tag(content=Path('app/static/status-led.js').read_text())
        page.evaluate('''() => {
          window.ledOptions={colors:{waiting:'#123456',success:'#008000'},
            labels:{waiting:'Aguardando',success:'Pronto'}};
          document.querySelector('main').append(RaijinStatusLed.create({state:'waiting',...ledOptions}));
        }''')
        led = page.locator('.raijin-status-led')
        assert led.get_attribute('title') == 'Aguardando'
        assert led.get_attribute('aria-label') == 'Aguardando'
        assert led.evaluate("e => getComputedStyle(e).backgroundColor") == 'rgb(18, 52, 86)'
        page.evaluate("RaijinStatusLed.update(document.querySelector('.raijin-status-led'),{state:'success',...ledOptions})")
        assert led.get_attribute('title') == 'Pronto'
        assert led.get_attribute('aria-label') == 'Pronto'
        assert led.evaluate("e => getComputedStyle(e).backgroundColor") == 'rgb(0, 128, 0)'
        page.evaluate("RaijinStatusLed.update(document.querySelector('.raijin-status-led'),{state:'off',decorative:true})")
        assert led.get_attribute('title') is None and led.get_attribute('aria-label') is None
        assert led.evaluate("e => getComputedStyle(e).backgroundColor") == 'rgb(0, 0, 0)'
        browser.close()
