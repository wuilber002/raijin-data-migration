"""Local AWS limits: scoped read, independent save, no summary scans."""
import os
from pathlib import Path

import pytest
from sqlalchemy import create_engine, event
from sqlalchemy.orm import Session

from app import main
from test_console_panel_reads_browser import page

limits = dict(discovery_requests_per_second=12, restore_poll_requests_per_second=8,
              restore_poll_concurrency=3)


def test_limits_need_only_the_selected_connection():
    engine = create_engine("sqlite://")
    main.AwsConnection.__table__.create(engine)
    with Session(engine) as session:
        session.add(main.AwsConnection(id=7, label="local", secret_ocid="test-only",
            aws_account_id="123456789012", default_region="us-east-1", control_bucket="test", **limits))
        session.commit()
        statements = []
        event.listen(engine, "before_cursor_execute", lambda c, cur, sql, *args: statements.append(sql))
        assert main.get_aws_connection_operational_limits(7, session) == limits
        assert len(statements) == 1
        with pytest.raises(main.HTTPException) as exc:
            main.get_aws_connection_operational_limits(8, session)
        assert exc.value.status_code == 404
    engine.dispose()


@pytest.fixture
def modal(page):
    html = Path('app/static/index.html').read_text()
    lines = html.splitlines()
    page.set_content('<div class="modal hidden" id="settings-topic-modal"><button>Open</button></div>'
                     + next(line for line in lines if 'id="aws-connection-limits-modal"' in line)
                     + next(line for line in lines if 'id="cost-pricing-modal"' in line))
    page.evaluate("""()=>{
      window.awsConnections=[{id:7,label:'Seven'},{id:8,label:'Eight'}];
      window.api=(path,options)=>new Promise((resolve,reject)=>calls.push({path,options,resolve,reject}));
      window.loadAwsConnections=async()=>{};
      window.closeSettingsTopicModal=()=>closeModal('#settings-topic-modal');
    }""")
    page.add_script_tag(content=Path('app/static/console-panel-reads.js').read_text())
    page.add_script_tag(content=next(line for line in lines if line.startswith('const modalStack=[];')))
    page.add_script_tag(content=next(line for line in lines if 'const id=modalStack.at(-1)' in line))
    page.add_script_tag(content=html[html.index('const costRateLabels='):html.index('let collectedPublicPricing=')])
    start = html.index('async function saveCostPricing(')
    page.add_script_tag(content=html[start:html.index('\n}', start)+2])
    page.add_script_tag(content=html[html.index('function closeAwsConnectionLimitsModal()'):
                                     html.index('const loadAwsConnectionsWithLimits=')])
    page.evaluate("openModal('#settings-topic-modal')")
    return page


browser = pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER') != '1', reason='Opt-in Chromium')


@browser
def test_limits_switch_close_and_late_response(modal):
    modal.evaluate('()=>{void editAwsConnectionLimits(7);void editAwsConnectionLimits(7)}')
    modal.wait_for_function('calls.length===1')
    assert 'Carregando' in modal.inner_text('#aws-connection-limits-form')
    assert modal.evaluate('calls[0].options.readTimeoutMs') == 0
    modal.evaluate('()=>{void editAwsConnectionLimits(8)}')
    modal.wait_for_function('calls.length===2')
    assert modal.evaluate('calls[0].options.signal.aborted')
    modal.keyboard.press('Escape')
    assert modal.is_visible('#settings-topic-modal:not(.hidden)')
    assert modal.evaluate('calls[1].options.signal.aborted')
    modal.evaluate('data=>calls.forEach(c=>c.resolve(data))', limits)
    assert modal.locator('#aws-connection-limits-modal.hidden').count() == 1
    assert modal.locator('#aws-limit-discovery').count() == 0


@browser
def test_limits_wait_for_tab_capacity_and_cancel_before_transport(modal):
    modal.evaluate("""()=>{
      window.busy=[1,2].map(n=>RaijinPanelReads.fetchLong('/busy/'+n,
          {signal:new AbortController().signal}));
    }""")
    modal.wait_for_function("calls.length===2")
    modal.evaluate("()=>{window.queued=editAwsConnectionLimits(7)}")
    assert 'Carregando' in modal.inner_text('#aws-connection-limits-form')
    modal.keyboard.press('Escape')
    modal.evaluate("""async()=>{
      calls.forEach(c=>c.resolve({}));
      await Promise.all([...busy,queued]);
    }""")
    assert modal.evaluate('calls.length') == 2
    modal.evaluate('()=>{void editAwsConnectionLimits(8)}')
    modal.wait_for_function('calls.length===3')
    assert modal.evaluate('calls[2].path') == '/api/aws-connections/8/operational-limits'


@browser
def test_tariffs_preserve_missing_prices_and_reject_wrong_connection(modal):
    data = main.CostPricingUpdate(aws_batch_job_usd=0).model_dump()
    modal.evaluate("()=>{void editCostPricing(7)}")
    modal.wait_for_function('calls.length===1')
    modal.evaluate('data=>calls[0].resolve(data)', dict(data, aws_connection_id=8))
    modal.wait_for_function("$('#cost-pricing-form').textContent.includes('indisponíveis')")
    assert modal.locator('#cost-pricing-form button').count() == 0
    modal.evaluate("()=>{void editCostPricing(7)}")
    modal.wait_for_function('calls.length===2')
    modal.evaluate('data=>calls[1].resolve(data)', dict(data, aws_connection_id=7))
    modal.wait_for_selector('#cost-currency')
    modal.evaluate("""()=>{const form=$('#cost-pricing-form');form.requestSubmit();form.requestSubmit()}""")
    assert modal.evaluate('calls.length') == 3
    assert modal.evaluate('calls[2].path') == '/api/aws-connections/7/cost-pricing'
    assert modal.evaluate('calls[2].options.method') == 'PUT'
    assert modal.evaluate('JSON.parse(calls[2].options.body)') == data
    modal.keyboard.press('Escape')
    modal.evaluate('()=>{void editCostPricing(8)}')
    modal.wait_for_function('calls.length===4')
    modal.evaluate('calls[2].resolve({})')
    assert modal.locator('#cost-pricing-modal:not(.hidden)').count() == 1
    assert 'Eight' in modal.inner_text('#cost-pricing-title')


@browser
def test_limits_bad_snapshot_and_single_save(modal):
    modal.evaluate('()=>{void editAwsConnectionLimits(7)}')
    modal.wait_for_function('calls.length===1')
    modal.evaluate('calls[0].resolve({})')
    modal.wait_for_function("$('#aws-connection-limits-form').textContent.includes('indisponíveis')")
    assert modal.locator('#aws-connection-limits-form button').count() == 0
    modal.evaluate('()=>{void editAwsConnectionLimits(7)}')
    modal.wait_for_function('calls.length===2')
    modal.evaluate('data=>calls[1].resolve(data)', limits)
    modal.wait_for_selector('#aws-limit-discovery')
    modal.evaluate("""()=>{const form=$('#aws-connection-limits-form');form.requestSubmit();form.requestSubmit()}""")
    assert modal.evaluate('calls.length') == 3
    assert modal.evaluate('calls[2].options.method') == 'PUT'
    assert modal.evaluate('JSON.parse(calls[2].options.body)') == limits
    modal.evaluate('()=>{closeAwsConnectionLimitsModal();void editAwsConnectionLimits(8)}')
    modal.wait_for_function('calls.length===4')
    modal.evaluate('calls[2].resolve({})')
    assert modal.locator('#aws-connection-limits-modal:not(.hidden)').count() == 1
    assert 'Eight' in modal.inner_text('#aws-connection-limits-title')
