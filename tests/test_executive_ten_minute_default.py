"""Only the original system policy changes; configuration remains authoritative."""
from datetime import timedelta
from uuid import uuid4

import pytest
from sqlalchemy import create_engine, event, select, text

from app import executive_export_policy as policy, executive_exports as exports, main
from app import console_read_models as producer
from app.production_migrations import migrate, PRODUCTION_SCHEMA_VERSION
from test_cost_pricing_reads_postgres import pricing_postgres
from test_executive_exports import service, queue, state
from test_restored_transfer_priority import session


@pytest.fixture(params=['sqlite','postgresql'])
def settings_db(request):
    engine=(create_engine('sqlite+pysqlite:///:memory:') if request.param=='sqlite'
        else request.getfixturevalue('pricing_postgres'))
    with engine.begin() as c:
        policy.install(c)
    yield engine
    engine.dispose()


def test_new_install_is_ten_minutes_and_install_never_overwrites_admin(settings_db):
    with settings_db.begin() as c:
        assert policy.get(c)['minimum_age_minutes']==10
        policy.configure(c,minimum_age_minutes=37,automatic_summaries=False,actor=99)
        before=policy.get(c)
        policy.install(c)
        assert policy.get(c)==before


@pytest.mark.parametrize('age,actor,automatic,expected',[
    (120,0,True,10), (120,99,True,120), (30,0,True,30),
    (15,42,True,15), (120,0,False,120), (120,99,False,120),
])
def test_only_original_seed_policy_adopts_new_default(settings_db,age,actor,automatic,expected):
    with settings_db.begin() as c:
        policy.configure(c,minimum_age_minutes=age,automatic_summaries=automatic,actor=actor)
        before=policy.get(c)
        changed=policy.adopt_original_default(c)
        after=policy.get(c)
        assert changed==(expected!=age)
        assert after['minimum_age_minutes']==expected
        assert after['automatic_summaries']==automatic and after['updated_by']==actor
        if not changed:
            assert after==before


def test_real_revision122_is_once_only_bounded_and_preserves_existing_work(service):
    migrate(service,main.Base.metadata)
    with service.begin() as c:
        current=producer.state(c)
        job=exports.enqueue(c,7,7,uuid4().hex)
        preserved_job=exports.get(c,job['id'],7)
        receipts=c.execute(text('SELECT * FROM raijin_schema_revisions WHERE version<122 ORDER BY version')).all()
    for age,actor,automatic,expected in ((120,0,True,10),(120,99,True,120),(17,0,True,17),(120,0,False,120)):
        with service.begin() as c:
            c.execute(text('DELETE FROM raijin_schema_revisions WHERE version>=122'))
            policy.configure(c,minimum_age_minutes=age,automatic_summaries=automatic,actor=actor)
            before=policy.get(c)
        statements=[]
        def guard(_c,_cursor,sql,*_args):
            normalized=' '.join(sql.lower().split());statements.append(normalized)
            assert not any('from '+name+' ' in normalized or 'join '+name+' ' in normalized for name in (
                'objects','sources','transfer_queue_items','console_read_contributions'))
            from queue_migration_checks import later_console_maintenance
            if not later_console_maintenance(normalized):
                assert not normalized.startswith(('update console_','delete from console_','insert into console_'))
        event.listen(service,'before_cursor_execute',guard)
        try:
            assert migrate(service,main.Base.metadata)==PRODUCTION_SCHEMA_VERSION
            assert migrate(service,main.Base.metadata)==PRODUCTION_SCHEMA_VERSION
        finally:
            event.remove(service,'before_cursor_execute',guard)
        with service.begin() as c:
            after=policy.get(c)
            assert after['minimum_age_minutes']==expected
            assert after['automatic_summaries']==automatic and after['updated_by']==actor
            if age==expected:
                assert after==before
            assert producer.state(c)==current
            assert exports.get(c,job['id'],7)==preserved_job
            assert c.execute(text('SELECT * FROM raijin_schema_revisions WHERE version<122 ORDER BY version')).all()==receipts
    # Saving120 after the migration (even as system/local actor) is respected
    # on future startup: the one-off migration must never become a repair loop.
    with service.begin() as c:
        policy.configure(c,minimum_age_minutes=120,automatic_summaries=True,actor=0)
        after=policy.get(c)
    migrate(service,main.Base.metadata)
    with service.connect() as c:
        assert policy.get(c)==after


def test_ten_minute_boundary_reuses_then_refreshes(service,monkeypatch):
    with service.begin() as c:
        policy.configure(c,minimum_age_minutes=10,automatic_summaries=False,actor=99)
    first=queue(service)
    assert exports.advance(service)
    with service.connect() as c:
        created=exports.utc(c.scalar(select(exports.artifacts.c.created_at)))
    monkeypatch.setattr(exports,'now',lambda:created+timedelta(minutes=10)-timedelta(microseconds=1))
    cached=queue(service,owner=8)
    assert cached['state']=='READY' and state(service,cached)['reused']
    monkeypatch.setattr(exports,'now',lambda:created+timedelta(minutes=10))
    refreshed=queue(service,owner=9)
    assert refreshed['state']=='QUEUED'
    assert exports.advance(service) and state(service,refreshed)['state']=='READY'
    assert state(service,first)['state']=='EXPIRED'
