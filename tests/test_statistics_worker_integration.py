"""Actual Kei loop preserves Root checkpoints across process-owner extraction."""
import json
from threading import Event

from sqlalchemy import select, text

from app import console_read_worker as worker, console_read_models as rm
from app import console_executive_readiness as readiness, console_read_scope as scope
from test_executive_preparation_quantum import quantum_db
from test_executive_summary_view import summary_service
from test_maintenance_http import http_runtime
from test_cost_pricing_reads_postgres import pricing_postgres


def test_private_postgres_pool_bounds_connection_and_lock_waits(pricing_postgres):
    from app.statistics_worker import create_statistics_engine
    private=create_statistics_engine(pricing_postgres)
    try:
        with private.connect() as connection:
            settings=connection.execute(text("SELECT current_setting('application_name'), "
                "current_setting('statement_timeout'), current_setting('lock_timeout')")).one()
            assert tuple(settings)==('raikou-kei','5s','1s')
        assert private.pool.size()==2 and private.pool._max_overflow==0
    finally:
        private.dispose()


def test_kei_restarts_continue_committed_inventory_without_rebuild(quantum_db,monkeypatch):
    engine,_client=quantum_db
    monkeypatch.setattr(worker.automation.Admission,'allowed',lambda self:True)
    monkeypatch.setattr(readiness,'preparation_turn',lambda *_args:1)
    monkeypatch.setattr(readiness,'_unfinished',lambda *_args:1)
    original=rm.consume_if_enabled
    generation=None
    for expected in (40,80):
        stop=Event()
        def consume(*args,**kwargs):
            result=original(*args,**kwargs)
            stop.set()
            return result
        monkeypatch.setattr(rm,'consume_if_enabled',consume)
        worker.start(engine,mode='producer',stop=stop,blocking=True,
            budget=worker.Budget(batch_size=40))
        with engine.connect() as connection:
            current=rm.state(connection)
            generation=generation or current['generation']
            assert current['generation']==generation
            cursor=connection.execute(select(scope.cursors).where(
                *readiness._key(current,1))).mappings().one()
            assert cursor['cursor_id']==expected and not cursor['done']
            turn=connection.execute(select(scope.cursors).where(
                *readiness._key(current,1,readiness.TURN))).mappings().one()
            assert json.loads(turn['cursor_key'])['performance']['restarts']==0
