"""Reference layout with real production CSS and existing draft handlers."""
import json
import os

import pytest
from test_wave_configuration_draft_browser import page

pytestmark = pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER') != '1', reason='Opt-in Chromium tests')


def dynamic_form(page, width, height):
    page.set_viewport_size(dict(width=width, height=height))
    page.locator('#wave-creation-method').select_option('dynamic')
    page.locator('#dynamic-wave-size').fill('5')
    page.evaluate('''() => {
      document.querySelector('#wave-configurations-source').textContent='Source: grar-rnaseq';
      document.querySelector('#dynamic-wave-preview').innerHTML='<strong>15.227</strong> objetos · <strong>14,4 TB</strong> · <strong>3</strong> waves previstas.<p><strong>Limite por wave:</strong> 5 TB · duração automática: 126h · reserva operacional: 42h.</p><p>Sem histórico suficiente: usando modelo de link, workers e multipart. Primeira janela prevista: restore 11/12/2026, 01:25:58 → transferência 13/12/2026, 01:25:58.</p>';
    }''')


def geometry(page):
    return page.evaluate('''() => {
      const rect=id=>{const r=document.getElementById(id).getBoundingClientRect();return {left:r.left,right:r.right,top:r.top,bottom:r.bottom,width:r.width,height:r.height}};
      return Object.fromEntries(['wave-creation-method','wave-create-submit','dynamic-wave-base-name','dynamic-wave-size','dynamic-wave-unit','dynamic-restore-days','dynamic-restore-tier','dynamic-storage-class','dynamic-transfer-release-policy'].map(id=>[id,rect(id)]));
    }''')


def test_reference_desktop_has_header_and_six_aligned_parameter_groups(page, record_property):
    dynamic_form(page, 1060, 670)
    boxes = geometry(page)
    controls = ['dynamic-wave-base-name', 'dynamic-wave-size', 'dynamic-wave-unit', 'dynamic-restore-days',
                'dynamic-restore-tier', 'dynamic-storage-class', 'dynamic-transfer-release-policy']
    tops = [boxes[key]['top'] for key in controls]
    assert max(tops)-min(tops) <= 1
    assert all(abs(boxes[key]['height']-42) <= 1 for key in controls)
    assert all(boxes[a]['right'] < boxes[b]['left'] for a, b in zip(controls, controls[1:]))
    assert abs(boxes['wave-creation-method']['top']-boxes['wave-create-submit']['top']) <= 1
    assert boxes['wave-creation-method']['width'] == 360
    assert boxes['wave-create-submit']['width'] < 240  # Intrinsic label width, not the former 360px.
    assert abs(boxes['dynamic-wave-size']['width']-boxes['dynamic-wave-unit']['width']) <= 1
    name = page.locator('#dynamic-wave-base-name')
    assert name.get_attribute('placeholder') == 'Opcional'
    counter = name.locator('..').locator('.wave-name-counter')
    assert counter.input_value() == '000'
    assert counter.is_disabled() and counter.get_attribute('readonly') is not None
    hints = page.locator('#dynamic-wave-form .help[data-help]')
    assert hints.count() == 6
    assert len(set(hints.evaluate_all('items => items.map(item => item.dataset.help)'))) == 6
    assert page.locator('#dynamic-storage-class').locator('..').inner_text().startswith('Classes de armazenamento\n')
    page.locator('#wave-configurations-modal .modal-panel').screenshot(path='/tmp/raijin-wave-configuration-desktop.png')
    overflow=page.locator('#wave-configurations-modal .modal-panel').evaluate('''el=>Array.from(el.querySelectorAll('*')).filter(c=>c.getClientRects().length&&c.getBoundingClientRect().right>el.getBoundingClientRect().right).map(c=>({id:c.id,tag:c.tagName,cls:c.className,right:c.getBoundingClientRect().right}))''')
    dimensions=page.locator('#wave-configurations-modal .modal-panel').evaluate('el=>({scroll:el.scrollWidth,client:el.clientWidth})')
    label_metrics=page.locator('#dynamic-wave-form>.field>span:first-child').evaluate_all('''els=>els.map(el=>{const s=getComputedStyle(el),r=document.createRange();r.selectNodeContents(el);return {text:el.textContent,font:s.font,width:el.clientWidth,textWidth:r.getBoundingClientRect().width}})''')
    assert dimensions['scroll']<=dimensions['client']+1, (overflow,dimensions,label_metrics)
    assert page.locator('#wave-create-submit').is_enabled()
    page.locator('#wave-configurations-modal .modal-panel').screenshot(path='/tmp/raijin-wave-configuration-desktop.png')
    record_property('wave_configuration_desktop_geometry', json.dumps(boxes))


@pytest.mark.parametrize('width,height', [(900, 700), (600, 800), (390, 844)])
def test_smaller_viewports_wrap_without_horizontal_clipping_and_keep_controls_usable(page, width, height):
    dynamic_form(page, width, height)
    panel = page.locator('#wave-configurations-modal .modal-panel')
    assert panel.evaluate('el=>el.scrollWidth<=el.clientWidth+1')
    page.locator('#dynamic-transfer-release-policy').scroll_into_view_if_needed()
    page.locator('#dynamic-transfer-release-policy').select_option('AFTER_ALL_RESTORED')
    assert page.locator('#dynamic-transfer-release-policy').input_value() == 'AFTER_ALL_RESTORED'
    assert geometry(page)['dynamic-wave-size']['top'] == geometry(page)['dynamic-wave-unit']['top']
    assert panel.evaluate('el=>el.getBoundingClientRect().bottom<=window.innerHeight')
