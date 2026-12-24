import json
from pathlib import Path
from threading import Event

from sqlalchemy import BigInteger, create_engine, text
from sqlalchemy.ext.compiler import compiles
from sqlalchemy.orm import Session

from app import main, real_worker
from app.production_migrations import PRODUCTION_SCHEMA_VERSION, migrate
from app.transfer_timing import TransferTiming


@compiles(BigInteger, 'sqlite')
def sqlite_big_integer(_type, _compiler, **_kwargs):
    return 'INTEGER'


def test_migration_from_128_preserves_data_and_disables_timing():
    engine = create_engine('sqlite://')
    assert migrate(engine, main.Base.metadata) == PRODUCTION_SCHEMA_VERSION
    with Session(engine) as session:
        settings = main.runtime_settings(session)
        settings.max_throughput_mbps = 777
        settings.raiju_transfer_timing_enabled = True
        session.commit()
    with engine.begin() as connection:
        connection.execute(text('ALTER TABLE runtime_settings DROP COLUMN raiju_transfer_timing_enabled'))
        connection.execute(text('DELETE FROM raijin_schema_revisions WHERE version >= 129'))
    assert migrate(engine, main.Base.metadata) == PRODUCTION_SCHEMA_VERSION
    assert migrate(engine, main.Base.metadata) == PRODUCTION_SCHEMA_VERSION
    with engine.connect() as connection:
        row = connection.execute(text('SELECT max_throughput_mbps, raiju_transfer_timing_enabled FROM runtime_settings WHERE id=1')).one()
        assert row == (777, 0)
    manifest = json.loads(Path('release-manifest.json').read_text())
    assert manifest['contracts']['database_schema'] == PRODUCTION_SCHEMA_VERSION
    assert manifest['database_migration']['required_revision'] == PRODUCTION_SCHEMA_VERSION


def test_setting_api_preserves_omitted_value_and_can_toggle():
    engine = create_engine('sqlite://')
    main.Base.metadata.create_all(engine)
    with Session(engine) as session:
        settings = main.runtime_settings(session)
        assert not main.settings_dict(settings)['raiju_transfer_timing_enabled']
        values = main.settings_dict(settings)
        values['raiju_transfer_timing_enabled'] = True
        values.pop('updated_at')
        values.pop('activity_auto_refresh_enabled')
        values.pop('deep_audit_queue_paused')
        values.pop('activity_refresh_seconds')
        values.pop('queue_timeline_wave_limit')
        assert main.update_settings(main.RuntimeSettingsUpdate(**values), session)['raiju_transfer_timing_enabled']
        values.pop('raiju_transfer_timing_enabled')
        assert main.update_settings(main.RuntimeSettingsUpdate(**values), session)['raiju_transfer_timing_enabled']
        values['raiju_transfer_timing_enabled'] = False
        assert not main.update_settings(main.RuntimeSettingsUpdate(**values), session)['raiju_transfer_timing_enabled']


def test_live_refresh_reads_separate_session_and_fails_closed(monkeypatch):
    engine = create_engine('sqlite://')
    main.Base.metadata.create_all(engine)
    with Session(engine) as session:
        settings = main.runtime_settings(session)
        settings.raiju_transfer_timing_enabled = True
        session.commit()
    monkeypatch.setattr(real_worker, 'SessionLocal', lambda: Session(engine))
    assert real_worker.read_transfer_timing_setting()
    with Session(engine) as session:
        session.get(main.RuntimeSettings, 1).raiju_transfer_timing_enabled = False
        session.commit()
    assert not real_worker.read_transfer_timing_setting()
    def unavailable(): raise RuntimeError('database unavailable')
    monkeypatch.setattr(real_worker, 'SessionLocal', unavailable)
    assert not real_worker.read_transfer_timing_setting()


def test_operational_form_loads_and_saves_toggle():
    html = Path('app/static/index.html').read_text()
    form = html[html.index('<section id="settings-operational"'):]
    form = form[:form.index('</section>')]
    assert 'id="set-raiju-transfer-timing" type="checkbox"' in form
    assert "$('#set-raiju-transfer-timing').checked=Boolean(data.raiju_transfer_timing_enabled)" in html
    assert "raiju_transfer_timing_enabled:$('#set-raiju-transfer-timing').checked" in html


def test_background_poller_does_not_block_dispatch_and_is_singleton(monkeypatch):
    entered, release = Event(), Event()
    def slow_read():
        entered.set()
        assert release.wait(3)
        return True
    monkeypatch.setattr(real_worker, 'read_transfer_timing_setting', slow_read)
    poller = real_worker.TransferTimingSettingsPoller(interval=0.01)
    poller.start(False)
    thread = poller._thread
    poller.start(True)
    try:
        assert poller._thread is thread and entered.wait(2)
        assert not poller.enabled  # read is blocked, but the dispatcher isn't
        release.set()
        thread_done = Event()
        for _ in range(100):
            if poller.enabled:
                thread_done.set()
                break
            thread_done.wait(0.01)
        assert poller.enabled
    finally:
        release.set()
        poller._stop.set()
        thread.join(timeout=3)
    assert not thread.is_alive()
