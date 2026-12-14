"""Interactive contract for the backup configuration modal."""
import os
from pathlib import Path

import pytest

pytestmark = pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER') != '1', reason='Opt-in Chromium')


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
            if(path==='/api/admin/postgres-backup/buckets')return {buckets:[{name:'z-used',lifecycle_state:'ACTIVE',projects:['Projeto A']},{name:'raijin-backups',lifecycle_state:'active',projects:[]},{name:'in-use',lifecycle_state:'active',projects:['Projeto A']},{name:'alpha',lifecycle_state:'ACTIVE',projects:[]},{name:'unknown',lifecycle_state:null,projects:[]}]};
            if(path==='/api/platform/status')return {available:true,services:{postgres_backup_timer:'active'}};
            if(path.endsWith('/configuration') && !opts.method)return {configured:false,last_executions:{}};
            if(path.endsWith('/test-access'))return {namespace:'discovered-ns',read_checked:true,write_checked:false};
            if(path.endsWith('/configuration'))return {...data,configured:true,revision:1,namespace:'discovered-ns'};
            if(path.endsWith('/run'))return {state:'PENDING'};
            throw Error('unexpected request');
          };
        }''')
        page.add_script_tag(content=Path('app/static/backup-settings.js').read_text())
        page.locator('#settings-menu-options button').click()
        modal = page.locator('#postgres-backup-modal')
        page.wait_for_function("document.querySelector('[data-scheduler]').textContent.includes('ativo')")
        assert modal.locator('[name=region]').is_disabled()
        assert modal.locator('[name=bucket] option[value="in-use"]').is_disabled()
        assert 'Projeto A' in modal.locator('[name=bucket] option[value="in-use"]').inner_text()
        assert modal.locator('[name=bucket] option').evaluate_all('(nodes) => nodes.slice(1).map(n => n.value)') == ['alpha', 'raijin-backups', 'in-use', 'unknown', 'z-used']
        assert modal.locator('[name=bucket] option[value="unknown"]').is_disabled()
        assert 'estado desconhecido' in modal.locator('[name=bucket] option[value="unknown"]').inner_text()
        modal.locator('[name=bucket]').select_option('raijin-backups')
        assert modal.locator('[name=region]').is_enabled()
        modal.locator('[name=region]').fill('sa-saopaulo-1')
        modal.locator('[name=automatic_prefix]').fill('postgres/daily')
        modal.locator('[name=update_prefix]').fill('postgres/update')
        modal.locator('[name=restore_prefix]').fill('postgres/restore')
        modal.get_by_role('button', name='Consultar acesso ao bucket').click()
        assert modal.locator('[name=namespace]').input_value() == 'discovered-ns'
        assert 'gravação ainda não foi comprovada' in modal.locator('[data-info]').inner_text()
        modal.get_by_role('button', name='Salvar configuração').click()
        page.wait_for_function("requests.some(r=>r.path.endsWith('/configuration') && r.method==='POST')")
        saved = page.evaluate("requests.find(r=>r.path.endsWith('/configuration') && r.method==='POST').data")
        assert 'namespace' not in saved and saved['restore_prefix'] == 'postgres/restore'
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
