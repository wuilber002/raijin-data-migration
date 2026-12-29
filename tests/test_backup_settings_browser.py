"""Interactive contract for the backup configuration modal."""
import json
import os
from pathlib import Path

import pytest

pytestmark = pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER') != '1', reason='Opt-in Chromium')


def test_backup_language_switch_translates_history_without_touching_unsaved_fields():
    playwright=pytest.importorskip('playwright.sync_api')
    catalogs={locale:json.loads(Path(f'app/static/locales/{locale}.json').read_text()) for locale in ('en-US','pt-BR')}
    with playwright.sync_playwright() as p:
        browser=p.chromium.launch(headless=True);page=browser.new_page()
        page.set_content('<div id="settings-menu-options"></div>')
        page.evaluate("""catalogs=>{
          window.locale='pt-BR';window.raijinLocale=()=>locale;
          window.t=(key,args={})=>(catalogs[locale][key]||key).replace(/{{([a-z]+)}}/gi,(_,name)=>args[name]??'');
          window.uiText=key=>catalogs[locale][key]||key;
          window.openModal=id=>document.querySelector(id).classList.remove('hidden');
          window.calls=[];window.api=async (path, options={})=>{
            calls.push(path);
            if (options.method==='POST')throw Object.assign(new Error('host-only error'),{code:'BACKUP_DESTINATION_UNAVAILABLE'});
            if(path==='/api/platform/status')return {available:true,services:{postgres_backup_timer:'active'}};
            if(path.endsWith('/buckets'))return {buckets:[{name:'backups',region:'us-east-1',lifecycle_state:'active'}]};
            const job={kind:'update',state:'SUCCEEDED',started_at:'2026-12-21T14:00:00Z',object_name:'exact-name.dump'};
            return {revision:1,configured:true,namespace:'exact-namespace',region:'us-east-1',bucket:'backups',
              automatic_prefix:'daily',update_prefix:'updates',restore_prefix:'restore',
              last_executions:{update:job},recent_executions:[job]};
          };
        }""",catalogs)
        page.add_script_tag(content=Path('app/static/backup-settings.js').read_text())
        page.locator('#settings-menu-options button').click()
        page.wait_for_function("document.querySelector('[data-job]').textContent.includes('Concluído e verificado')")
        page.locator('[name=update_prefix]').fill('draft-not-saved')
        before=page.evaluate('calls.length')
        page.evaluate("locale='en-US';document.dispatchEvent(new Event('raijin:language-changed'))")
        assert 'Pre-update: Completed and verified' in page.locator('[data-job]').inner_text()
        dialog = page.get_by_role('dialog')
        assert dialog.get_by_role('heading', name='PostgreSQL backup').is_visible()
        assert dialog.get_by_label('Pre-update backup prefix').input_value() == 'draft-not-saved'
        assert dialog.get_by_role('button', name='Check bucket access').is_visible()
        assert page.locator('#settings-menu-options button small').inner_text() == 'Destination and schedule'
        assert 'exact-name.dump' in page.locator('[data-job]').inner_text()
        assert page.locator('[name=namespace]').input_value()=='exact-namespace'
        assert page.locator('[name=update_prefix]').input_value()=='draft-not-saved'
        assert page.evaluate('calls.length')==before
        page.evaluate("locale='pt-BR';document.dispatchEvent(new Event('raijin:language-changed'))")
        assert 'Concluído e verificado' in page.locator('[data-job]').inner_text()
        assert dialog.get_by_role('heading', name='Backup PostgreSQL').is_visible()
        dialog.get_by_role('button', name='Consultar acesso ao bucket').click()
        assert 'bucket na região descoberta' in dialog.locator('[data-info]').inner_text()
        assert 'host-only error' not in dialog.locator('[data-info]').inner_text()
        page.evaluate("locale='en-US';document.dispatchEvent(new Event('raijin:language-changed'))")
        assert 'bucket could not be confirmed in the discovered region' in dialog.locator('[data-info]').inner_text()
        assert page.evaluate('calls.length') == before + 1
        browser.close()


def test_escape_cancels_backup_reads_and_reopen_ignores_late_results():
    playwright=pytest.importorskip('playwright.sync_api')
    handler=next(line for line in Path('app/static/index.html').read_text().splitlines()
                 if line.startswith("document.addEventListener('keydown',event=>{if(event.key!=='Escape')"))
    with playwright.sync_playwright() as p:
        browser=p.chromium.launch(headless=True);page=browser.new_page()
        page.set_content('<button id="settings-menu-trigger"></button><div id="settings-menu-options"></div>')
        page.add_script_tag(content='''const modalStack=[];
          window.openModal=id=>{modalStack.push(id);document.querySelector(id).classList.remove('hidden')};
          window.closeModal=id=>{modalStack.pop();document.querySelector(id).classList.add('hidden')};
          window.calls=[];window.api=(path,options={})=>{
            if(path==='/api/platform/status')return Promise.resolve({available:false});
            return new Promise(resolve=>calls.push({path,signal:options.signal,resolve}));
          };''')
        page.add_script_tag(content=handler)
        page.add_script_tag(content=Path('app/static/console-panel-reads.js').read_text())
        page.add_script_tag(content=Path('app/static/backup-settings.js').read_text())
        page.locator('#settings-menu-options button').click()
        page.wait_for_function('calls.length===2')
        page.keyboard.press('Escape')
        assert page.locator('#postgres-backup-modal').evaluate("element=>element.classList.contains('hidden')")
        assert page.evaluate('calls.slice(0,2).every(call=>call.signal.aborted)')
        page.locator('#settings-menu-options button').click()
        page.wait_for_function('calls.length===4')
        page.evaluate('''()=>{for(const call of calls.slice(2))call.resolve(call.path.endsWith('/buckets')
          ?{buckets:[{name:'new',region:'sa-east-1',lifecycle_state:'active'}]}
          :{configured:true,revision:1,bucket:'new',last_executions:{}})}''')
        page.wait_for_function("document.querySelector('[name=bucket]').value==='new' && !document.querySelector('[name=bucket]').disabled")
        page.evaluate('''()=>{for(const call of calls.slice(0,2))call.resolve(call.path.endsWith('/buckets')
          ?{buckets:[{name:'old',region:'sa-east-1',lifecycle_state:'active'}]}
          :{configured:true,revision:2,bucket:'old',last_executions:{}})}''')
        page.wait_for_timeout(100)
        assert page.locator('[name=bucket]').input_value()=='new'
        assert page.locator('[name=bucket] option[value=old]').count()==0
        browser.close()


def test_bucket_refresh_waits_for_managed_catalog_and_preserves_old_selection():
    playwright=pytest.importorskip('playwright.sync_api')
    with playwright.sync_playwright() as p:
        browser=p.chromium.launch(headless=True);page=browser.new_page()
        page.set_content('<button id="settings-menu-trigger"></button><div id="settings-menu-options"></div>')
        page.evaluate('''()=>{window.openModal=id=>document.querySelector(id).classList.remove('hidden');
          window.closeModal=id=>document.querySelector(id).classList.add('hidden');window.calls=[];window.reads=0;
          const timer=window.setTimeout;window.setTimeout=(fn,ms,...args)=>{if(ms>=5000&&ms<7000){window.resumeCatalog=fn;return timer(()=>{},ms)}return timer(fn,ms,...args)};
          window.api=async(path,options={})=>{calls.push({path,method:options.method||'GET',managed:!!options.managedRead});
            if(path==='/api/oci/buckets/refresh')return {};
            if(path==='/api/platform/status')return {available:false};
            if(path.endsWith('/buckets')){reads++;if(reads===2)return {raijin_async_read:{state:'WAITING',retry_after_seconds:5}};
              return {buckets:[{name:'backup',region:'sa-east-1',lifecycle_state:'active'}]};}
            return {configured:true,revision:1,bucket:'backup',last_executions:{}};
          }}''')
        page.add_script_tag(content=Path('app/static/console-panel-reads.js').read_text())
        page.add_script_tag(content=Path('app/static/backup-settings.js').read_text())
        page.locator('#settings-menu-options button').click()
        page.wait_for_function("document.querySelector('[name=bucket]').value==='backup' && !document.querySelector('[name=bucket]').disabled")
        page.locator('[data-refresh-buckets]').click()
        page.wait_for_function('typeof resumeCatalog === "function"')
        assert page.locator('[name=bucket]').input_value()=='backup'
        assert page.evaluate("calls.filter(c=>c.path==='/api/oci/buckets/refresh').length")==1
        page.evaluate('resumeCatalog()')
        page.wait_for_function("document.querySelector('[data-info]').textContent.includes('Lista de buckets atualizada')")
        assert page.evaluate("calls.filter(c=>c.path.endsWith('/buckets')).every(c=>c.managed)")
        assert page.locator('[name=bucket]').input_value()=='backup'
        browser.close()


def test_bucket_refresh_closing_cancels_read_and_ignores_late_result():
    playwright=pytest.importorskip('playwright.sync_api')
    with playwright.sync_playwright() as p:
        browser=p.chromium.launch(headless=True);page=browser.new_page()
        page.set_content('<button id="settings-menu-trigger"></button><div id="settings-menu-options"></div>')
        page.evaluate('''()=>{window.openModal=id=>document.querySelector(id).classList.remove('hidden');
          window.closeModal=id=>document.querySelector(id).classList.add('hidden');window.reads=0;
          window.api=async(path,options={})=>{
            if(path==='/api/oci/buckets/refresh')return {};
            if(path==='/api/platform/status')return {available:false};
            if(path.endsWith('/buckets')){if(++reads===2)return new Promise(resolve=>window.finishOldCatalog=resolve);
              return {buckets:[{name:'backup',region:'sa-east-1',lifecycle_state:'active'}]};}
            return {configured:true,revision:1,bucket:'backup',last_executions:{}};
          }}''')
        page.add_script_tag(content=Path('app/static/console-panel-reads.js').read_text())
        page.add_script_tag(content=Path('app/static/backup-settings.js').read_text())
        page.locator('#settings-menu-options button').click()
        page.wait_for_function("document.querySelector('[name=bucket]').value==='backup' && !document.querySelector('[name=bucket]').disabled")
        page.locator('[data-refresh-buckets]').click();page.wait_for_function('typeof finishOldCatalog === "function"')
        page.locator('#postgres-backup-modal [data-close]').click()
        page.locator('#settings-menu-options button').click()
        page.wait_for_function("reads===3 && document.querySelector('[name=bucket]').value==='backup'")
        page.evaluate("finishOldCatalog({buckets:[{name:'old',region:'sa-east-1',lifecycle_state:'active'}]})")
        page.wait_for_timeout(100)
        assert page.locator('[name=bucket]').input_value()=='backup'
        assert page.locator('[name=bucket] option[value=old]').count()==0
        browser.close()


def test_backup_waiting_read_pauses_in_hidden_tab():
    playwright=pytest.importorskip('playwright.sync_api')
    with playwright.sync_playwright() as p:
        browser=p.chromium.launch(headless=True);page=browser.new_page()
        page.set_content('<button id="settings-menu-trigger"></button><div id="settings-menu-options"></div>')
        page.evaluate('''()=>{window.hiddenState=false;Object.defineProperty(document,'hidden',{configurable:true,get:()=>hiddenState});
          window.openModal=id=>document.querySelector(id).classList.remove('hidden');window.closeModal=id=>document.querySelector(id).classList.add('hidden');
          const timer=window.setTimeout;window.setTimeout=(fn,ms,...args)=>{if(ms>=5000&&ms<7000){window.resumeBackup=fn;return timer(()=>{},ms)}return timer(fn,ms,...args)};
          window.attempts=0;window.api=async path=>{
            if(path==='/api/platform/status')return {available:false};
            if(path.endsWith('/buckets'))return {buckets:[{name:'backup',region:'sa-east-1',lifecycle_state:'active',projects:[]}]};
            if(++attempts===1)return {raijin_async_read:{state:'WAITING',retry_after_seconds:5}};
            return {configured:true,revision:1,bucket:'backup',last_executions:{}};
          }}''')
        page.add_script_tag(content=Path('app/static/console-panel-reads.js').read_text())
        page.add_script_tag(content=Path('app/static/backup-settings.js').read_text())
        page.locator('#settings-menu-options button').click()
        page.wait_for_function('typeof resumeBackup === "function"')
        page.evaluate("hiddenState=true;document.dispatchEvent(new Event('visibilitychange'));resumeBackup()")
        page.wait_for_timeout(100)
        assert page.evaluate('attempts')==1
        assert page.locator('[name=bucket]').is_disabled()
        page.evaluate("hiddenState=false;document.dispatchEvent(new Event('visibilitychange'))")
        page.wait_for_function("document.querySelector('[name=bucket]').value==='backup' && !document.querySelector('[name=bucket]').disabled")
        assert page.evaluate('attempts')==2
        browser.close()


def test_reopened_backup_scheduler_does_not_inherit_or_lose_old_inflight_state():
    playwright=pytest.importorskip('playwright.sync_api')
    with playwright.sync_playwright() as p:
        browser=p.chromium.launch(headless=True);page=browser.new_page()
        page.set_content('<button id="settings-menu-trigger"></button><div id="settings-menu-options"></div>')
        page.evaluate('''()=>{window.openModal=id=>document.querySelector(id).classList.remove('hidden');
          window.closeModal=id=>document.querySelector(id).classList.add('hidden');window.schedulerReads=[];
          window.api=async path=>{
            if(path==='/api/platform/status')return new Promise(resolve=>schedulerReads.push(resolve));
            if(path.endsWith('/buckets'))return {buckets:[]};
            return {configured:false,last_executions:{}};
          }}''')
        page.add_script_tag(content=Path('app/static/backup-settings.js').read_text())
        page.locator('#settings-menu-options button').click();page.wait_for_function('schedulerReads.length===1')
        page.locator('#postgres-backup-modal [data-close]').click()
        page.locator('#settings-menu-options button').click();page.wait_for_function('schedulerReads.length===2')
        page.evaluate("schedulerReads[0]({available:true,services:{postgres_backup_timer:'inactive'}})")
        page.wait_for_timeout(50)
        page.evaluate("document.dispatchEvent(new Event('visibilitychange'))")
        page.wait_for_timeout(50)
        assert page.evaluate('schedulerReads.length')==2
        page.evaluate("schedulerReads[1]({available:true,services:{postgres_backup_timer:'active'}})")
        page.wait_for_function("document.querySelector('[data-scheduler]').textContent.includes('ativo')")
        browser.close()


def test_reopened_backup_job_poll_ignores_old_flight_completion():
    playwright=pytest.importorskip('playwright.sync_api')
    with playwright.sync_playwright() as p:
        browser=p.chromium.launch(headless=True);page=browser.new_page()
        page.set_content('<button id="settings-menu-trigger"></button><div id="settings-menu-options"></div>')
        page.evaluate('''()=>{window.openModal=id=>document.querySelector(id).classList.remove('hidden');
          window.closeModal=id=>document.querySelector(id).classList.add('hidden');window.deferPoll=false;window.pollReads=[];
          window.api=async path=>{
            if(path==='/api/platform/status')return {available:false};
            if(path.endsWith('/buckets'))return {buckets:[]};
            if(deferPoll)return new Promise(resolve=>pollReads.push(resolve));
            return {configured:false,last_executions:{}};
          }}''')
        page.add_script_tag(content=Path('app/static/backup-settings.js').read_text())
        page.locator('#settings-menu-options button').click()
        page.wait_for_function("document.querySelector('[data-info]').textContent.includes('Nenhuma configuração')")
        page.evaluate("deferPoll=true;document.dispatchEvent(new Event('visibilitychange'))")
        page.wait_for_function('pollReads.length===1')
        page.locator('#postgres-backup-modal [data-close]').click()
        page.evaluate('deferPoll=false')
        page.locator('#settings-menu-options button').click()
        page.wait_for_function("document.querySelector('[data-info]').textContent.includes('Nenhuma configuração')")
        page.evaluate("deferPoll=true;document.dispatchEvent(new Event('visibilitychange'))")
        page.wait_for_function('pollReads.length===2')
        page.evaluate('pollReads[0]({last_executions:{}})')
        page.wait_for_timeout(50)
        page.evaluate("document.dispatchEvent(new Event('visibilitychange'))")
        page.wait_for_timeout(50)
        assert page.evaluate('pollReads.length')==2
        page.evaluate("pollReads[1]({last_executions:{daily:{state:'SUCCEEDED',started_at:'2026-12-15T12:00:00Z'}}})")
        page.wait_for_function("document.querySelector('[data-job]').textContent.includes('Concluído e verificado')")
        browser.close()


@pytest.mark.parametrize('first',['configuration','buckets'])
def test_backup_modal_loads_sections_independently_without_enabling_early(first):
    playwright=pytest.importorskip('playwright.sync_api')
    with playwright.sync_playwright() as p:
        browser=p.chromium.launch(headless=True);page=browser.new_page()
        page.set_content('<button id="settings-menu-trigger"></button><div id="settings-menu-options"></div>')
        page.evaluate('''()=>{window.calls=[];window.openModal=id=>document.querySelector(id).classList.remove('hidden');
          window.closeModal=id=>document.querySelector(id).classList.add('hidden');
          window.api=(path,options={})=>path==='/api/platform/status'?Promise.resolve({available:false})
            :new Promise(resolve=>calls.push({path,options,resolve}))}''')
        page.add_script_tag(content=Path('app/static/console-panel-reads.js').read_text())
        page.add_script_tag(content=Path('app/static/backup-settings.js').read_text())
        page.locator('#settings-menu-options button').click()
        page.wait_for_function('calls.length===2')
        assert page.locator('#postgres-backup-modal').is_visible()
        assert page.locator('[name=bucket]').is_disabled()
        assert page.evaluate('calls.every(call=>call.options.readTimeoutMs===0)')
        config="calls.find(call=>call.path.endsWith('/configuration')).resolve({configured:true,revision:1,bucket:'backup',automatic_prefix:'salvo',last_executions:{}})"
        catalog="calls.find(call=>call.path.endsWith('/buckets')).resolve({buckets:[{name:'backup',region:'sa-vinhedo-1',lifecycle_state:'active',projects:[]}]})"
        page.evaluate(config if first=='configuration' else catalog)
        if first=='configuration':
            page.wait_for_function("document.querySelector('[name=automatic_prefix]').value==='salvo'")
        else:
            page.wait_for_function("document.querySelector('[name=bucket] option[value=backup]')!==null")
        assert page.locator('[name=bucket]').is_disabled()
        assert page.locator('[data-form] button[type=submit]').is_disabled()
        page.evaluate(catalog if first=='configuration' else config)
        page.wait_for_function("!document.querySelector('[name=bucket]').disabled")
        assert page.locator('[name=bucket]').input_value()=='backup'
        assert page.locator('[name=automatic_prefix]').input_value()=='salvo'
        assert page.locator('[data-form] button[type=submit]').is_enabled()
        browser.close()


def test_backup_modal_discards_late_results_after_close_and_reopen():
    playwright=pytest.importorskip('playwright.sync_api')
    with playwright.sync_playwright() as p:
        browser=p.chromium.launch(headless=True);page=browser.new_page()
        page.set_content('<button id="settings-menu-trigger"></button><div id="settings-menu-options"></div>')
        page.evaluate('''()=>{window.calls=[];window.openModal=id=>document.querySelector(id).classList.remove('hidden');
          window.closeModal=id=>document.querySelector(id).classList.add('hidden');
          window.api=(path,options={})=>path==='/api/platform/status'?Promise.resolve({available:false})
            :new Promise(resolve=>calls.push({path,options,resolve}))}''')
        page.add_script_tag(content=Path('app/static/console-panel-reads.js').read_text())
        page.add_script_tag(content=Path('app/static/backup-settings.js').read_text())
        page.locator('#settings-menu-options button').click();page.wait_for_function('calls.length===2')
        page.locator('#postgres-backup-modal [data-close]').click()
        assert page.evaluate('calls.every(call=>call.options.signal.aborted)')
        page.locator('#settings-menu-options button').click();page.wait_for_function('calls.length===4')
        page.evaluate('''()=>{calls[0].resolve({configured:true,revision:1,bucket:'old',automatic_prefix:'old'});
          calls[1].resolve({buckets:[{name:'old',region:'sa-east-1',lifecycle_state:'active'}]});
          calls[2].resolve({configured:true,revision:2,bucket:'new',automatic_prefix:'new'});
          calls[3].resolve({buckets:[{name:'new',region:'sa-east-1',lifecycle_state:'active'}]})}''')
        page.wait_for_function("document.querySelector('[name=bucket]').value==='new'")
        assert page.locator('[name=automatic_prefix]').input_value()=='new'
        assert page.locator('[name=bucket] option[value=old]').count()==0
        browser.close()


def test_backup_modal_invalid_bucket_catalog_never_enables_save():
    playwright=pytest.importorskip('playwright.sync_api')
    with playwright.sync_playwright() as p:
        browser=p.chromium.launch(headless=True);page=browser.new_page()
        page.set_content('<button id="settings-menu-trigger"></button><div id="settings-menu-options"></div>')
        page.evaluate('''()=>{window.openModal=id=>document.querySelector(id).classList.remove('hidden');
          window.closeModal=id=>document.querySelector(id).classList.add('hidden');
          window.api=async path=>path.endsWith('/buckets')?{buckets:[null]}
            :path==='/api/platform/status'?{available:false}:{configured:true,revision:1,bucket:'saved',region:'sa-east-1'}}''')
        page.add_script_tag(content=Path('app/static/backup-settings.js').read_text())
        page.locator('#settings-menu-options button').click()
        page.wait_for_function("document.querySelector('[data-info]').textContent.includes('lista de buckets')")
        assert page.locator('[name=bucket]').is_disabled()
        assert page.locator('[data-form] button[type=submit]').is_disabled()
        browser.close()


def test_backup_modal_invalid_configuration_never_enables_save():
    playwright=pytest.importorskip('playwright.sync_api')
    with playwright.sync_playwright() as p:
        browser=p.chromium.launch(headless=True);page=browser.new_page()
        page.set_content('<button id="settings-menu-trigger"></button><div id="settings-menu-options"></div>')
        page.evaluate('''()=>{window.openModal=id=>document.querySelector(id).classList.remove('hidden');
          window.closeModal=id=>document.querySelector(id).classList.add('hidden');
          window.api=async path=>path.endsWith('/buckets')?{buckets:[{name:'b',region:'sa-east-1',lifecycle_state:'active'}]}
            :path==='/api/platform/status'?{available:false}:null}''')
        page.add_script_tag(content=Path('app/static/backup-settings.js').read_text())
        page.locator('#settings-menu-options button').click()
        page.wait_for_function("document.querySelector('[data-info]').textContent.includes('configuração incompatível')")
        assert page.locator('[name=bucket]').is_disabled()
        assert page.locator('[data-form] button[type=submit]').is_disabled()
        browser.close()


def test_backup_polling_pauses_while_tab_hidden_and_resumes_once():
    playwright=pytest.importorskip('playwright.sync_api')
    with playwright.sync_playwright() as p:
        browser=p.chromium.launch(headless=True);page=browser.new_page()
        page.set_content('<button id="settings-menu-trigger"></button><div id="settings-menu-options"></div>')
        page.evaluate('''()=>{window.calls=[];window.intervals=[];window.hiddenState=false;
          Object.defineProperty(document,'hidden',{configurable:true,get:()=>hiddenState});
          window.setInterval=(fn,ms)=>(intervals.push({fn,ms}),intervals.length);window.clearInterval=()=>{};
          window.openModal=id=>document.querySelector(id).classList.remove('hidden');
          window.closeModal=id=>document.querySelector(id).classList.add('hidden');
          window.api=async path=>{calls.push(path);return path.endsWith('/buckets')?{buckets:[]}
            :path==='/api/platform/status'?{available:true,services:{postgres_backup_timer:'active'}}
            :{configured:false,last_executions:{}}}}''')
        page.add_script_tag(content=Path('app/static/backup-settings.js').read_text())
        page.locator('#settings-menu-options button').click();page.wait_for_function('intervals.length===1')
        page.wait_for_function("document.querySelector('[data-scheduler]').textContent.includes('ativo')")
        before=page.evaluate('calls.length')
        page.evaluate("hiddenState=true;intervals[0].fn()")
        assert page.evaluate('calls.length')==before
        page.evaluate("hiddenState=false;document.dispatchEvent(new Event('visibilitychange'))")
        page.wait_for_function('calls.length>=5')
        assert page.evaluate('calls.length')==before+2
        browser.close()


def test_backup_idle_polling_is_throttled_and_active_polling_remains_frequent():
    playwright=pytest.importorskip('playwright.sync_api')
    with playwright.sync_playwright() as p:
        browser=p.chromium.launch(headless=True);page=browser.new_page()
        page.set_content('<button id="settings-menu-trigger"></button><div id="settings-menu-options"></div>')
        page.evaluate('''()=>{window.clock=100000;Date.now=()=>clock;window.calls=[];window.intervals=[];window.activeJob=false;
          window.setInterval=(fn,ms)=>(intervals.push({fn,ms}),intervals.length);window.clearInterval=()=>{};
          window.openModal=id=>document.querySelector(id).classList.remove('hidden');window.closeModal=id=>document.querySelector(id).classList.add('hidden');
          window.api=async path=>{calls.push(path);if(path.endsWith('/buckets'))return {buckets:[]};
            if(path==='/api/platform/status')return {available:false};
            if(window.denied){const error=Error('negado');error.status=403;throw error}
            return {configured:false,last_executions:activeJob?{daily:{state:'UPLOADING',started_at:'2026-12-15T12:00:00Z'}}:{}};
          }}''')
        page.add_script_tag(content=Path('app/static/backup-settings.js').read_text())
        page.locator('#settings-menu-options button').click();page.wait_for_function('intervals.length===1')
        count=lambda:page.evaluate("calls.filter(path=>path.endsWith('/configuration')).length")
        assert count()==1
        page.evaluate('clock+=10000;intervals[0].fn()');page.wait_for_timeout(30)
        assert count()==1
        page.evaluate('clock+=50000;activeJob=true;intervals[0].fn()')
        page.wait_for_function("document.querySelector('[data-job]').textContent.includes('Enviando')")
        assert count()==2
        page.evaluate('clock+=10000;intervals[0].fn()')
        page.wait_for_function("calls.filter(path=>path.endsWith('/configuration')).length===3")
        page.wait_for_timeout(30)
        page.evaluate('clock+=10000;denied=true;intervals[0].fn()')
        page.wait_for_function("document.querySelector('[data-job-warning]').textContent.includes('preservados')")
        page.evaluate('clock+=600000;intervals[0].fn()');page.wait_for_timeout(30)
        assert count()==4
        page.evaluate("denied=false;document.dispatchEvent(new Event('visibilitychange'))")
        page.wait_for_function("calls.filter(path=>path.endsWith('/configuration')).length===5")
        browser.close()


def test_backup_save_and_incomplete_poll_preserve_dated_history():
    playwright=pytest.importorskip('playwright.sync_api')
    with playwright.sync_playwright() as p:
        browser=p.chromium.launch(headless=True);page=browser.new_page()
        page.set_content('<div id="settings-menu-options"></div>')
        page.evaluate('''()=>{
          window.openModal=id=>document.querySelector(id).classList.remove('hidden');
          window.closeModal=id=>document.querySelector(id).classList.add('hidden');
          window.posts=[];window.invalid=false;
          window.api=async(path,opts={})=>{
            if(path.endsWith('/buckets'))return {buckets:[{name:'b',region:'sa-east-1',lifecycle_state:'active',projects:[]}]};
            if(path==='/api/platform/status')return {available:false};
            const config={configured:true,bucket:'b',revision:1,automatic_prefix:'a',update_prefix:'u',restore_prefix:'r'};
            if(opts.method){posts.push(path);return {...config,revision:2}}
            const job={kind:'update',state:'SUCCEEDED',started_at:'2026-12-15T12:00:00Z',object_name:'saved.dump'};
            return invalid ? {...config,last_executions:{},recent_executions:[null]}
              : {...config,last_executions:{update:job},recent_executions:[job]};
          }
        }''')
        page.add_script_tag(content=Path('app/static/backup-settings.js').read_text())
        page.locator('#settings-menu-options button').click()
        page.locator('details summary').click()
        page.locator('button[type=submit]').click()
        assert page.evaluate('posts') == ['/api/admin/postgres-backup/configuration']
        assert 'saved.dump' in page.locator('[data-history]').inner_text()
        stamp=page.locator('[data-job-time]').inner_text()
        assert stamp
        page.evaluate("invalid=true;document.dispatchEvent(new Event('visibilitychange'))")
        page.wait_for_function("document.querySelector('[data-job-warning]').textContent.includes('preservados')")
        assert 'saved.dump' in page.locator('[data-job]').inner_text()
        assert 'saved.dump' in page.locator('[data-history]').inner_text()
        assert page.locator('[data-job-time]').inner_text()==stamp
        assert page.locator('details').evaluate('node=>node.open')
        browser.close()


def test_backup_poll_failure_preserves_last_job_and_recovers():
    playwright=pytest.importorskip('playwright.sync_api')
    with playwright.sync_playwright() as p:
        browser=p.chromium.launch(headless=True);page=browser.new_page()
        page.set_content('<button id="settings-menu-trigger"></button><div id="settings-menu-options"></div>')
        page.evaluate('''()=>{window.mode='ok';window.intervals=[];
          window.setInterval=(fn,ms)=>(intervals.push({fn,ms}),intervals.length);window.clearInterval=()=>{};
          window.openModal=id=>document.querySelector(id).classList.remove('hidden');window.closeModal=id=>document.querySelector(id).classList.add('hidden');
          window.api=async path=>{if(path.endsWith('/buckets'))return {buckets:[]};if(path==='/api/platform/status')return {available:false};
            if(mode==='fail')throw Error('banco indisponível');return {configured:false,last_executions:{daily:{state:'SUCCEEDED',started_at:'2026-12-15T12:00:00Z'}}}}}''')
        page.add_script_tag(content=Path('app/static/backup-settings.js').read_text())
        page.locator('#settings-menu-options button').click();page.wait_for_function('intervals.length===1')
        old=page.locator('[data-job]').inner_text();assert 'Concluído' in old
        page.evaluate("mode='fail';document.dispatchEvent(new Event('visibilitychange'))")
        page.wait_for_function("document.querySelector('[data-job-warning]').textContent.includes('preservados')")
        assert page.locator('[data-job]').inner_text()==old
        page.evaluate("mode='ok';document.dispatchEvent(new Event('visibilitychange'))")
        page.wait_for_function("document.querySelector('[data-job-warning]').textContent==='' ")
        assert page.locator('[data-job]').inner_text()==old
        browser.close()


def test_old_bucket_access_result_does_not_overwrite_reopened_modal():
    playwright=pytest.importorskip('playwright.sync_api')
    with playwright.sync_playwright() as p:
        browser=p.chromium.launch(headless=True);page=browser.new_page()
        page.set_content('<button id="settings-menu-trigger"></button><div id="settings-menu-options"></div>')
        page.evaluate('''()=>{window.openModal=id=>document.querySelector(id).classList.remove('hidden');
          window.closeModal=id=>document.querySelector(id).classList.add('hidden');
          window.api=(path,options={})=>{
            if(path.endsWith('/test-access'))return new Promise(resolve=>window.finishAccess=resolve);
            if(path.endsWith('/buckets'))return Promise.resolve({buckets:[{name:'b',region:'sa-east-1',lifecycle_state:'active'}]});
            if(path==='/api/platform/status')return Promise.resolve({available:false});
            return Promise.resolve({configured:true,revision:1,bucket:'b',namespace:'current',last_executions:{}});
          }}''')
        page.add_script_tag(content=Path('app/static/backup-settings.js').read_text())
        page.locator('#settings-menu-options button').click()
        page.wait_for_function("!document.querySelector('[data-access]').disabled")
        page.locator('[data-access]').click();page.wait_for_function('Boolean(window.finishAccess)')
        page.locator('#postgres-backup-modal [data-close]').click();page.locator('#settings-menu-options button').click()
        page.wait_for_function("document.querySelector('[name=namespace]').value==='current'")
        page.evaluate("finishAccess({region:'us-east-1',namespace:'old'})")
        assert page.locator('[name=namespace]').input_value()=='current'
        assert page.locator('[name=region]').input_value()=='sa-east-1'
        browser.close()


def test_late_backup_save_blocks_reopened_form_until_refreshed():
    playwright=pytest.importorskip('playwright.sync_api')
    with playwright.sync_playwright() as p:
        browser=p.chromium.launch(headless=True);page=browser.new_page()
        page.set_content('<button id="settings-menu-trigger"></button><div id="settings-menu-options"></div>')
        page.evaluate('''()=>{window.openModal=id=>document.querySelector(id).classList.remove('hidden');
          window.closeModal=id=>document.querySelector(id).classList.add('hidden');
          window.api=(path,options={})=>{
            if(path.endsWith('/configuration')&&options.method==='POST')return new Promise(resolve=>window.finishSave=resolve);
            if(path.endsWith('/buckets'))return Promise.resolve({buckets:[{name:'b',region:'sa-east-1',lifecycle_state:'active'}]});
            if(path==='/api/platform/status')return Promise.resolve({available:false});
            return Promise.resolve({configured:true,revision:1,bucket:'b',namespace:'current',automatic_prefix:'a',update_prefix:'u',restore_prefix:'r',last_executions:{}});
          }}''')
        page.add_script_tag(content=Path('app/static/backup-settings.js').read_text())
        page.locator('#settings-menu-options button').click()
        page.wait_for_function("!document.querySelector('[data-form] button[type=submit]').disabled")
        page.locator('[data-form] button[type=submit]').click();page.wait_for_function('Boolean(window.finishSave)')
        page.locator('#postgres-backup-modal [data-close]').click();page.locator('#settings-menu-options button').click()
        page.wait_for_function("document.querySelector('[name=automatic_prefix]').value==='a'")
        page.evaluate("finishSave({configured:true,revision:2,bucket:'b',automatic_prefix:'stale'})")
        page.wait_for_function("document.querySelector('[data-info]').textContent.includes('anterior foi salva')")
        assert page.locator('[name=automatic_prefix]').input_value()=='a'
        assert page.locator('[name=bucket]').is_disabled()
        assert page.locator('[data-form] button[type=submit]').is_disabled()
        browser.close()


def test_operator_can_configure_and_request_backup_without_sending_namespace():
    playwright = pytest.importorskip('playwright.sync_api')
    with playwright.sync_playwright() as p:
        browser = p.chromium.launch(headless=True)
        page = browser.new_page()
        page.set_content('<button id="settings-menu-trigger"></button><div id="settings-menu-options"></div>')
        page.evaluate('''() => {
          window.requests=[];
          window.openModal=id=>document.querySelector(id).classList.remove('hidden');
          window.closeModal=id=>document.querySelector(id).classList.add('hidden');
          window.api=async(path,opts={})=>{
            const data=opts.body?JSON.parse(opts.body):null; requests.push({path,method:opts.method||'GET',data});
            if(path==='/api/admin/postgres-backup/buckets')return {buckets:[{name:'z-used',lifecycle_state:'ACTIVE',region:'sa-vinhedo-1',projects:['Projeto A']},{name:'raijin-backups',lifecycle_state:'active',region:'sa-vinhedo-1',projects:[]},{name:'in-use',lifecycle_state:'active',region:'sa-vinhedo-1',projects:['Projeto A']},{name:'alpha',lifecycle_state:'ACTIVE',region:'sa-saopaulo-1',projects:[]},{name:'unknown',lifecycle_state:null,projects:[]}]};
            if(path==='/api/platform/status')return {available:true,services:{postgres_backup_timer:'active'}};
            if(path.endsWith('/configuration') && !opts.method)return {configured:false,last_executions:{}};
            if(path.endsWith('/test-access'))return {namespace:'discovered-ns',region:'sa-vinhedo-1',read_checked:true,write_checked:false};
            if(path.endsWith('/configuration'))return {...data,configured:true,revision:1,namespace:'discovered-ns',region:'sa-vinhedo-1'};
            if(path.endsWith('/run'))return {state:'PENDING'};
            throw Error('unexpected request');
          };
        }''')
        page.add_script_tag(content=Path('app/static/backup-settings.js').read_text())
        page.locator('#settings-menu-options button').click()
        modal = page.locator('#postgres-backup-modal')
        page.wait_for_function("document.querySelector('[data-scheduler]').textContent.includes('ativo')")
        assert modal.locator('[name=region]').is_disabled()
        assert modal.locator('[name=bucket] option[value="in-use"]').evaluate('option=>option.disabled')
        assert 'Projeto A' in modal.locator('[name=bucket] option[value="in-use"]').inner_text()
        assert modal.locator('[name=bucket] option').evaluate_all('(nodes) => nodes.slice(1).map(n => n.value)') == ['alpha', 'raijin-backups', 'in-use', 'unknown', 'z-used']
        assert modal.locator('[name=bucket] option[value="unknown"]').evaluate('option=>option.disabled')
        assert 'estado desconhecido' in modal.locator('[name=bucket] option[value="unknown"]').inner_text()
        modal.locator('[name=bucket]').select_option('raijin-backups')
        assert modal.locator('[name=region]').is_enabled()
        assert modal.locator('[name=region]').input_value() == 'sa-vinhedo-1'
        assert modal.locator('[name=region]').get_attribute('readonly') is not None
        modal.locator('[name=automatic_prefix]').fill('postgres/daily')
        modal.locator('[name=update_prefix]').fill('postgres/update')
        modal.locator('[name=restore_prefix]').fill('postgres/restore')
        modal.get_by_role('button', name='Consultar acesso ao bucket').click()
        assert modal.locator('[name=namespace]').input_value() == 'discovered-ns'
        assert 'gravação ainda não foi comprovada' in modal.locator('[data-info]').inner_text()
        modal.get_by_role('button', name='Salvar configuração').click()
        page.wait_for_function("requests.some(r=>r.path.endsWith('/configuration') && r.method==='POST')")
        saved = page.evaluate("requests.find(r=>r.path.endsWith('/configuration') && r.method==='POST').data")
        assert 'namespace' not in saved and 'region' not in saved and saved['restore_prefix'] == 'postgres/restore'
        modal.get_by_role('button', name='Executar backup agora').click()
        page.wait_for_function("requests.some(r=>r.path.endsWith('/run'))")
        assert len(page.evaluate("requests.find(r=>r.path.endsWith('/run')).data.request_id")) == 32
        browser.close()


def test_saved_configuration_remains_visible_if_bucket_listing_fails():
    playwright = pytest.importorskip('playwright.sync_api')
    with playwright.sync_playwright() as p:
        browser = p.chromium.launch(headless=True)
        page = browser.new_page()
        page.set_content('<button id="settings-menu-trigger"></button><div id="settings-menu-options"></div>')
        page.evaluate('''() => {
          window.openModal=id=>document.querySelector(id).classList.remove('hidden');
          window.closeModal=id=>document.querySelector(id).classList.add('hidden');
          window.api=async(path)=>{
            if(path==='/api/admin/postgres-backup/buckets') throw Error('unavailable');
            if(path==='/api/platform/status') return {available:false};
            return {configured:true,revision:1,bucket:'existing',namespace:'ns',region:'sa-saopaulo-1',last_executions:{}};
          };
        }''')
        page.add_script_tag(content=Path('app/static/backup-settings.js').read_text())
        page.locator('#settings-menu-options button').click()
        modal = page.locator('#postgres-backup-modal')
        page.wait_for_function("document.querySelector('[data-info]').textContent.includes('lista de buckets')")
        assert modal.locator('[name=bucket]').input_value() == 'existing'
        page.wait_for_function("document.querySelector('[data-scheduler]').textContent.includes('desconhecido')")
        browser.close()


def test_backup_actions_are_reachable_in_short_viewport():
    playwright = pytest.importorskip('playwright.sync_api')
    with playwright.sync_playwright() as p:
        browser = p.chromium.launch(headless=True)
        page = browser.new_page(viewport={'width': 800, 'height': 480})
        page.set_content('''<style>.modal{position:fixed;inset:0;display:flex;align-items:center;justify-content:center;padding:1rem}
        .modal.hidden{display:none}.settings-topic-modal-panel{display:flex;flex-direction:column;max-height:calc(100vh - 2rem);overflow:hidden}
        .field{display:flex;flex-direction:column}input,select,button{padding:.6rem}</style>
        <button id="settings-menu-trigger"></button><div id="settings-menu-options"></div>''')
        page.evaluate('''() => {window.openModal=id=>document.querySelector(id).classList.remove('hidden');
          window.closeModal=id=>document.querySelector(id).classList.add('hidden');
          window.api=async(path)=>path.endsWith('/buckets') ? {buckets:[{name:'b',region:'sa-vinhedo-1',lifecycle_state:'active',projects:[]}]} : {configured:false}; }''')
        page.add_script_tag(content=Path('app/static/backup-settings.js').read_text())
        page.locator('#settings-menu-options button').click()
        modal = page.locator('#postgres-backup-modal')
        modal.locator('[name=bucket]').select_option('b')
        panel = modal.locator('.modal-panel')
        assert panel.evaluate("e => getComputedStyle(e).overflowY") == 'auto'
        button = modal.get_by_role('button', name='Salvar configuração')
        button.scroll_into_view_if_needed()
        box = button.bounding_box()
        assert box and 0 <= box['y'] and box['y'] + box['height'] <= 480
        assert button.is_enabled()
        browser.close()


def test_private_bucket_selection_resolves_region_automatically():
    playwright = pytest.importorskip('playwright.sync_api')
    with playwright.sync_playwright() as p:
        browser = p.chromium.launch(headless=True)
        page = browser.new_page()
        page.set_content('<button id="settings-menu-trigger"></button><div id="settings-menu-options"></div>')
        page.evaluate('''() => {window.openModal=id=>document.querySelector(id).classList.remove('hidden');
          window.closeModal=id=>document.querySelector(id).classList.add('hidden');
          window.api=async(path,opts={})=>{
            if(path.endsWith('/buckets')) return {buckets:[{name:'private',region:null,resolvable:true,lifecycle_state:'active',projects:[]}]};
            if(path.endsWith('/test-access')) return {region:'sa-vinhedo-1',namespace:'ns'};
            return {configured:false};
          }; }''')
        page.add_script_tag(content=Path('app/static/backup-settings.js').read_text())
        page.locator('#settings-menu-options button').click()
        modal = page.locator('#postgres-backup-modal')
        modal.locator('[name=bucket]').select_option('private')
        page.wait_for_function("document.querySelector('[name=region]').value==='sa-vinhedo-1'")
        assert modal.locator('[name=namespace]').input_value() == 'ns'
        assert modal.get_by_role('button', name='Salvar configuração').is_enabled()
        browser.close()
