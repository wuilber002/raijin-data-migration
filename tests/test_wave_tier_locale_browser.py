"""Tier charts and progress tables localize retained data in place."""
import os
from pathlib import Path

import pytest

from test_console_locale_audit_browser import shell
from test_restore_statistics_browser import browser

pytestmark = pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER') != '1', reason='Opt-in Chromium')


@pytest.fixture
def tiers(shell):
    page = shell
    html = Path('app/static/index.html').read_text()
    page.evaluate("""() => {
      window.$=selector=>document.querySelector(selector);
      window.selectedWave=64;window.reads=[];
      window.payload={wave_id:64,objects:1235,storage_tiers:[
        {storage_class:'GLACIER',objects:1234,bytes:1234567890,
          transferred_objects:621,transferred_bytes:617283945},
        {storage_class:'UNKNOWN',objects:1,bytes:0,
          transferred_objects:0,transferred_bytes:0}
      ]};
      window.report=async id=>{reads.push(id);return payload};
      $('#wave-report-modal').classList.remove('hidden');
    }""")
    for name in ('fmt', 'bytes'):
        formatter = next(line for line in html.splitlines() if line.startswith('const '+name+' ='))
        page.add_script_tag(content=formatter.replace('const '+name+' =','window.'+name+' =',1))
    for asset in ('s3-tier-icon.js', 's3-tier-chart.js', 'wave-report-tiers.js'):
        page.add_script_tag(path='app/static/'+asset)
    return page


@pytest.mark.parametrize('width', [390, 1440])
@pytest.mark.parametrize('initial,target', [('en','pt'), ('pt','en')])
@pytest.mark.parametrize('metric', ['percent', 'objects', 'bytes'])
def test_report_tiers_switch_in_place_with_metric_and_icon_focus(tiers, width, initial, target, metric):
    page = tiers
    page.set_viewport_size({'width':width,'height':900})
    page.evaluate('(locale)=>setLanguage(locale)', initial)
    page.evaluate('report(64)')
    root = page.locator('#wave-report-content > .wave-tiers')
    root.locator('select').select_option(metric)
    icon = root.locator('tbody .s3-tier-icon')
    page.evaluate("""() => {
      const root=document.querySelector('.wave-tiers');
      window.retained=[root,root.querySelector('select'),root.querySelector('tbody'),
        root.querySelector('tbody .s3-tier-icon'),root.querySelector('.s3-tier-slice')];
    }""")
    icon.focus()
    page.locator('#raijin-context-tooltip').wait_for(state='visible')
    page.evaluate('(locale)=>setLanguage(locale)', target)
    assert page.evaluate("""() => {
      const root=document.querySelector('.wave-tiers');
      return retained.every((node,index)=>node===[root,root.querySelector('select'),
        root.querySelector('tbody'),root.querySelector('tbody .s3-tier-icon'),
        root.querySelector('.s3-tier-slice')][index]);
    }""")
    assert icon.evaluate('(node)=>document.activeElement===node')
    assert root.locator('select').input_value() == metric
    assert root.locator('select').get_attribute('aria-label') == ('Tier metric' if target == 'en' else 'Medida por tier')
    assert root.locator('h3').inner_text() == ('S3 tier distribution' if target == 'en' else 'Distribuição por tier S3')
    assert root.locator('select option').all_text_contents() == (
        ['Percentage','Files','Size'] if target == 'en' else ['Porcentagem','Arquivos','Tamanho'])
    assert root.locator('tbody th').last.inner_text() == ('Unknown' if target == 'en' else 'Não informado')
    first = root.locator('.s3-tier-chart li > span').first.inner_text()
    if metric == 'percent':
        assert first == ('99.92%' if target == 'en' else '99,92%')
        assert root.locator('tbody td > span').first.inner_text() == ('50.32%' if target == 'en' else '50,32%')
    elif metric == 'objects':
        assert first == ('1,234' if target == 'en' else '1.234')
        assert root.locator('tbody td > span').first.inner_text() == ('621 / 1,234' if target == 'en' else '621 / 1.234')
    else:
        assert first == ('1.15 GB' if target == 'en' else '1,15 GB')
    tooltip = page.locator('#raijin-context-tooltip')
    assert ('Size:' if target == 'en' else 'Tamanho:') in tooltip.inner_text()
    assert ('Files:' if target == 'en' else 'Arquivos:') in tooltip.inner_text()
    assert ('1,234' if target == 'en' else '1.234') in tooltip.inner_text()
    assert page.evaluate('reads') == [64]
    assert root.locator('[title]').count() == 0


@pytest.mark.parametrize('initial,target', [('en','pt'), ('pt','en')])
def test_restore_totals_keep_cells_and_keyboard_help(tiers, initial, target):
    page = tiers
    page.evaluate('(locale)=>setLanguage(locale)', initial)
    page.evaluate("raijinRestoreTierProgress(document.querySelector('#wave-report-content'),payload)")
    root = page.locator('#wave-report-content > .wave-tiers')
    icon = root.locator('tbody .s3-tier-icon')
    icon.focus()
    page.evaluate("window.retainedCell=document.querySelector('.restore-tier-totals tbody td')")
    page.evaluate('(locale)=>setLanguage(locale)', target)
    assert page.evaluate("retainedCell===document.querySelector('.restore-tier-totals tbody td')")
    assert root.locator('thead th').all_text_contents() == (
        ['S3 tier','Files','Size','Files transferred within tier'] if target == 'en'
        else ['Tier S3','Arquivos','Tamanho','Arquivos transferidos no tier'])
    assert root.locator('tbody tr').first.locator('td').first.inner_text() == ('1,234' if target == 'en' else '1.234')
    assert root.locator('tbody tr').first.locator('td').nth(1).inner_text() == ('1.15 GB' if target == 'en' else '1,15 GB')
    assert icon.evaluate('(node)=>node===document.activeElement')
    assert page.evaluate('reads') == []


@pytest.mark.parametrize('initial,target', [('en','pt'), ('pt','en')])
@pytest.mark.parametrize('objects', [0, 1])
def test_missing_and_empty_reports_update_without_loading(tiers, initial, target, objects):
    page = tiers
    page.evaluate('(locale)=>setLanguage(locale)', initial)
    page.evaluate('(objects)=>{payload.objects=objects;payload.storage_tiers=null;return report(64)}', objects)
    page.evaluate('(locale)=>setLanguage(locale)', target)
    root = page.locator('#wave-report-content > .wave-tiers')
    key = 'empty' if objects == 0 else 'missingTotals'
    assert root.locator('p').inner_text() == page.evaluate("(key)=>t('s3TierChart.'+key)", key)
    assert page.evaluate('reads') == [64]


@pytest.mark.parametrize('initial,target', [('en','pt'), ('pt','en')])
def test_shared_source_chart_keeps_selector_and_does_not_trigger_change(tiers, initial, target):
    page = tiers
    page.evaluate('(locale)=>setLanguage(locale)', initial)
    page.evaluate("""() => {
      document.querySelector('#wave-report-modal').classList.add('hidden');
      document.querySelectorAll('.view').forEach(node=>node.classList.remove('active'));
      document.querySelector('#view-migrations').classList.add('active');
      const host=document.querySelector('#source-summary');
      window.retainedSelector=RaijinS3TierChart.metricSelector();
      retainedSelector.value='objects';window.metricChanges=0;
      retainedSelector.onchange=()=>metricChanges++;
      RaijinS3TierChart.render(host,payload.storage_tiers,{metric:'objects',selector:retainedSelector});
    }""")
    select = page.locator('#source-summary select')
    assert select.is_visible()
    select.focus()
    page.evaluate('(locale)=>setLanguage(locale)', target)
    assert select.evaluate('(node)=>node===retainedSelector&&node===document.activeElement')
    assert select.input_value() == 'objects'
    assert select.get_attribute('aria-label') == ('Tier metric' if target == 'en' else 'Medida por tier')
    assert page.locator('#source-summary li > span').first.inner_text() == ('1,234' if target == 'en' else '1.234')
    assert page.evaluate('[metricChanges,reads.length]') == [0, 0]
