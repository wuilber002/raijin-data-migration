"""Project closure remains safe while independent reads arrive late."""
import json
import os
from pathlib import Path

import pytest

pytestmark = pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER') != '1', reason='Opt-in Chromium UI tests')


def test_closure_history_preview_and_context_are_independent():
    playwright = pytest.importorskip('playwright.sync_api')
    shell = Path('app/static/index.html').read_text()
    code = shell[shell.index('  const projectClosureView='):shell.index('  // The project is the navigation context:')]
    escape_handler = next(line for line in shell.splitlines() if "const id=modalStack.at(-1)" in line)
    with playwright.sync_playwright() as p:
        browser = p.chromium.launch(headless=True)
        page = browser.new_page()
        page.set_content('''<section id="project-closure-modal" class="hidden"><div id="project-closure-content"></div>
          <button id="project-closure-issue"></button><div class="field"><input id="project-closure-reason"></div>
          <a id="project-closure-preview-pdf"></a></section>''')
        page.evaluate('''() => {
          window.$=s=>document.querySelector(s);window.raijinSelectedProjectId='1';
          window.raijinLocale=()=> 'pt-BR';window.fmt=v=>String(v);window.bytes=v=>String(v)+' B';
          window.escape=v=>{const e=document.createElement('span');e.textContent=String(v??'');return e.innerHTML};
          window.modalStack=[];window.openModal=s=>{modalStack.push(s);$(s).classList.remove('hidden')};
          window.closeModal=s=>{modalStack.splice(modalStack.lastIndexOf(s),1);$(s).classList.add('hidden')};
          window.calls=[];window.RaijinPanelReads={fetchLong:(path,options)=>new Promise((resolve,reject)=>calls.push({path,options,resolve,reject}))};
          window.say=()=>{};window.api=()=>new Promise(resolve=>{window.finishIssue=resolve});
        }''')
        page.add_script_tag(content=code)
        page.add_script_tag(content=escape_handler)
        page.evaluate('void openProjectClosureModal()')
        pdf=page.locator('#project-closure-preview-pdf')
        assert pdf.get_attribute('href') is None
        assert page.locator('#project-closure-issue').is_disabled()
        assert page.evaluate('calls.length') == 2
        assert page.evaluate('calls[0].options.managedRead') is True
        page.evaluate('calls[1].resolve([])')
        assert 'Nenhuma revisão' in page.locator('[data-closure-history]').inner_text()
        assert 'Avaliando' in page.locator('[data-closure-preview]').inner_text()
        page.evaluate("calls[0].resolve({ready:true,next_revision:2,blockers:[],project:{inventory:{objects:null,transferred_objects:0,bytes:null,transferred_bytes:0}}})")
        assert '0 / —' in page.locator('[data-closure-preview]').inner_text()
        assert pdf.get_attribute('href')=='/api/migration-projects/1/closure-preview.pdf'
        assert page.locator('#project-closure-issue').is_enabled()
        page.locator('#project-closure-reason').fill('Nova revisão')
        catalogs={locale:json.loads(Path(f'app/static/locales/{locale}.json').read_text())
                  for locale in ('en-US','pt-BR')}
        page.evaluate("""catalogs=>{
          window.raijinLocale=()=> 'en-US';
          window.t=(key,values={})=>(catalogs['en-US'][key]||key).replace(/{{(\w+)}}/g,(_,name)=>values[name]??'');
          document.dispatchEvent(new CustomEvent('raijin:language-changed'));
        }""",catalogs)
        assert 'Project ready for closure' in page.locator('[data-closure-preview]').inner_text()
        assert page.evaluate("""closureBlocker({code:'DELIVERY_INCOMPLETE',
            description:'Source Salvar: entrega/integridade incompleta (7/11).'})""") == 'Source Salvar: Delivery or integrity incomplete (7/11).'
        assert page.evaluate("""closureBlocker({code:'PENDING_TASKS',
            description:'Há 12 tarefa(s) operacional(is) pendente(s).'})""") == 'Pending operational tasks: 12.'
        assert page.evaluate("closureBlocker({code:'UNKNOWN',description:'Salvar'})") == 'Salvar'
        assert page.evaluate("closureText('reasonRequired')") == 'Enter a reason for the new revision.'
        assert 'No final revision has been issued' in page.locator('[data-closure-history]').inner_text()
        assert page.locator('#project-closure-reason').input_value()=='Nova revisão'
        assert page.evaluate('calls.length')==2
        page.evaluate("window.t=undefined;window.raijinLocale=()=> 'pt-BR';document.dispatchEvent(new CustomEvent('raijin:language-changed'))")
        page.locator('#project-closure-issue').click()
        page.evaluate("window.raijinSelectedProjectId='2';document.dispatchEvent(new CustomEvent('raijin:project-changed'));void openProjectClosureModal()")
        page.evaluate("finishIssue({report_id:'r1',revision:2})")
        assert page.locator('#project-closure-issue').is_disabled()
        assert page.evaluate('calls.length') == 4  # Completion must not reopen a different project.
        assert pdf.get_attribute('href') is None
        page.evaluate("calls[3].resolve([]);calls[2].resolve({ready:'yes',next_revision:1,blockers:[]})")
        assert 'Resposta de avaliação incompatível' in page.locator('[data-closure-preview]').inner_text()
        assert page.locator('#project-closure-issue').is_disabled()
        page.evaluate("void openProjectClosureModal();calls[5].resolve([]);calls[4].resolve({ready:true,next_revision:1,blockers:[{code:'PENDING',description:'pendente'}]})")
        assert 'Resposta de avaliação incompatível' in page.locator('[data-closure-preview]').inner_text()
        assert page.locator('#project-closure-issue').is_disabled()
        page.evaluate("window.raijinSelectedProjectId='3';document.dispatchEvent(new CustomEvent('raijin:project-changed'));void openProjectClosureModal()")
        page.keyboard.press('Escape')
        assert page.evaluate('calls[6].options.signal.aborted') is True
        page.evaluate("calls[6].resolve({ready:true,next_revision:1,blockers:[]})")
        assert page.locator('#project-closure-issue').is_disabled()
        assert page.locator('#project-closure-modal').get_attribute('class') == 'hidden'
        browser.close()
