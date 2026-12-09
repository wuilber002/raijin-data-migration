"""Render the API's retry progress with the actual historical-board renderer."""
import os

from fastapi.encoders import jsonable_encoder
import pytest

from test_flight_board_retry_progress import retry_board
from test_flight_board_totals_browser import board_page, browser

pytestmark = pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER') != '1',
                               reason='Opt-in Chromium tests')


@pytest.mark.parametrize('status', ['COMPLETED', 'TRANSFERRED', 'VERIFIED'])
@pytest.mark.parametrize('scope', ['run', 'source'])
def test_finished_wave_64_renders_100_percent_after_historical_attempts(browser, tmp_path, status, scope):
    page = board_page(browser)
    errors = []
    page.on('pageerror', lambda error: errors.append(str(error)))
    try:
        data = jsonable_encoder(retry_board(status, scope=scope))
        page.evaluate("data=>renderFlightBoardModal(data,'Histórico de bordo — execução #49','Timeline')", data)
        row = page.locator('.flight-board-restore-row')
        assert row.locator('.flight-board-label').inner_text().startswith('#64:')
        assert row.locator('.flight-board-wave-progress-label').inner_text() == '100% Concluído'
        table = page.locator('.flight-board-table')
        assert table.locator('.queue-state').inner_text() == status
        assert 'Entrega preservada' not in table.inner_text()
        assert not errors
        if status == 'COMPLETED' and scope == 'run':
            page.screenshot(path=str(tmp_path / 'wave-64-completed-label.png'), full_page=True)
    finally:
        page.close()


@pytest.mark.parametrize('status', ['RESTORE_SCHEDULED', 'RESTORING'])
def test_active_retry_does_not_render_old_delivery_as_current_restore_progress(browser, status):
    page = board_page(browser)
    try:
        data = jsonable_encoder(retry_board(status, transferred=2))
        page.evaluate("data=>renderFlightBoardModal(data,'Histórico de bordo — execução #49','Timeline')", data)
        assert page.locator('.flight-board-wave-progress-label').count() == 0
        assert 'Entrega preservada da tentativa anterior:' in page.locator('.flight-board-table').inner_text()
        assert '75% Entrega preservada' in page.locator('.flight-board-table').inner_text()
    finally:
        page.close()
