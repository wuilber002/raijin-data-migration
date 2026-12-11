"""The edit form must show the stored region, never a convenient default."""
import os
from pathlib import Path
import pytest

pytestmark = pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER') != '1', reason='Opt-in Chromium test')


def test_saved_region_and_missing_profile_are_not_misrepresented():
    playwright = pytest.importorskip('playwright.sync_api')
    page_source = Path('app/static/index.html').read_text()
    function = next(line for line in page_source.splitlines() if line.startswith('function applyAwsConnectionRegion('))
    lock_function = next(line for line in page_source.splitlines() if line.startswith('function setSourceEditConfigurationLocked('))
    with playwright.sync_playwright() as runner:
        browser = runner.chromium.launch(headless=True)
        page = browser.new_page()
        page.set_content('<select id="aws-connection"><option value="2" selected>connection</option></select><input id="region">')
        page.evaluate("window.$=s=>document.querySelector(s);window.awsConnections=[{id:2,regions:[{id:5,active:true,aws_region:'us-east-1',control_bucket:'control'}]}]")
        page.add_script_tag(content=function)
        page.evaluate("applyAwsConnectionRegion({aws_region:'sa-east-1',aws_connection_region_id:null})")
        assert page.locator('#region').input_value() == 'sa-east-1'
        assert 'sa-east-1' in page.locator('#aws-connection-region option:checked').inner_text()
        assert 'incompatível ou ausente' in page.locator('#aws-connection-region option:checked').inner_text()
        page.evaluate("applyAwsConnectionRegion({aws_region:'us-east-1',aws_connection_region_id:5})")
        assert page.locator('#aws-connection-region').input_value() == '5'
        assert page.locator('#region').input_value() == 'us-east-1'
        page.add_script_tag(content=lock_function)
        page.evaluate('setSourceEditConfigurationLocked(true)')
        assert page.locator('#aws-connection-region').is_disabled()
        page.evaluate('setSourceEditConfigurationLocked(false)')
        assert page.locator('#aws-connection-region').is_enabled()
        browser.close()
