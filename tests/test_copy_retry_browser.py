"""Opt-in real Chromium verification of copy recovery/menu without cloud access."""
import os
from pathlib import Path
import re

import pytest

pytestmark = pytest.mark.skipif(os.getenv("RAIJIN_TEST_BROWSER") != "1", reason="Opt-in Chromium tests")


def test_menu_selection_confirmation_and_stale_retry(tmp_path):
    playwright = pytest.importorskip("playwright.sync_api")
    shell = Path("app/static/index.html").read_text()
    controls = shell[shell.index("function waveActionButtons("):shell.index("function renderWaveHeads(")]
    normalizer = shell[shell.index("  function normalizeWaveActions(){"):shell.index("  document.addEventListener('click',event=>{for(const menu")]
    modal = shell[shell.index('<div id="copy-retry-modal"'):shell.index('<script src="/static/copy-retry.js"')]
    styles = ''.join(re.findall(r'<style[^>]*>(.*?)</style>', shell, re.S))
    source = Path("app/static/copy-retry.js").read_text()
    with playwright.sync_playwright() as p:
        browser = p.chromium.launch(headless=True)
        page = browser.new_page(viewport={"width":1200,"height":900})
        errors = []; page.on("pageerror", lambda error: errors.append(str(error)))
        page.set_content(f'<html><head><style>{styles}</style></head><body><div id="waves"><table><tbody><tr data-wave-status="TRANSFER_DRAINING"><td>#67</td><td class="actions"></td></tr></tbody></table></div><div id="wave-report-content"></div>{modal}</body></html>')
        page.evaluate('''() => {
          window.escape=String; window.bytes=n=>n+' B'; window.calls=[];
          window.openModal=id=>document.querySelector(id).classList.remove('hidden');
          window.closeModal=id=>document.querySelector(id).classList.add('hidden');
          window.report=async()=>({wave_id:67});
          window.api=async(path,options)=>{
            window.calls.push({path,options});
            if(options?.method==='POST'){
              if(window.failPost)throw new Error('Seleção mudou');
              return {requeued:1};
            }
            return {page_size:100,items:[
              {queue_item_id:611237,object_id:133624,size_bytes:722,storage_class:'STANDARD',eligible:true,fingerprint:'a'.repeat(64),oci_401_failures:4},
              {queue_item_id:9,object_id:10,size_bytes:1,eligible:false,blocked_reason:'Restore expirado <script>bad</script>'}]};
          };
        }''')
        page.add_script_tag(content=controls + normalizer)
        page.add_script_tag(content=source)
        page.evaluate("document.querySelector('.actions').innerHTML=waveActionButtons({id:67,status:'TRANSFER_DRAINING'}); normalizeWaveActions(); normalizeWaveActions()")
        assert page.locator('.wave-copy-retry-action').count() == 1
        page.locator('summary.wave-more-trigger').click()
        page.get_by_role('button', name='Retentar cópia com falha', exact=True).click()
        submit = page.get_by_role('button', name='Desbloquear e retentar cópia', exact=True)
        assert submit.is_disabled()
        assert page.get_by_label('Selecionar item de fila 9', exact=True).is_disabled()
        assert page.locator('#copy-retry-content script').count() == 0
        page.get_by_label('Selecionar item de fila 611237', exact=True).check()
        assert submit.is_disabled()
        page.get_by_label('Corrigi a causa', exact=False).check()
        assert submit.is_enabled()
        page.screenshot(path=str(tmp_path/'copy-retry-confirmation.png'))
        submit.click()
        page.get_by_text('1 item(ns) devolvido(s)', exact=False).wait_for()
        posts = page.evaluate("window.calls.filter(call=>call.options?.method==='POST')")
        assert len(posts) == 1 and posts[0]['path'] == '/api/waves/67/retry-copy'
        assert '611237' in posts[0]['options']['body'] and '133624' not in posts[0]['options']['body']
        page.get_by_role('button', name='Atualizar prévia').click()
        page.get_by_label('Selecionar item de fila 611237', exact=True).check()
        page.get_by_label('Corrigi a causa', exact=False).check()
        page.evaluate('window.failPost=true')
        page.get_by_role('button', name='Desbloquear e retentar cópia', exact=True).click()
        page.get_by_text('Não foi possível confirmar', exact=False).wait_for()
        assert not errors
        assert all('restore' not in call['path'] for call in posts)
        browser.close()
