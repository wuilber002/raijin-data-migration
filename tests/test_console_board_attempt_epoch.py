"""Experimental attempt signal is not a reader or consistency certificate."""
import pytest
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError

from app import console_flight_board_attempt_epoch as attempt, console_source_raw_epochs as raw
from test_console_source_raw_epochs import model, admitted, stamp, acknowledge_fixture
from test_cost_pricing_reads_postgres import pricing_postgres


def test_batch_detection_ignores_malformed_non_string_kind():
    assert raw._experimental_receipts_ready(None,[{'kind':[]},None,{'kind':'objects'}]) is False


def test_attempt_hook_signals_old_new_and_subscribed_owners(model):
    engine,_=model
    with engine.begin() as connection:
        connection.execute(text('CREATE TABLE restore_attempts (id bigint PRIMARY KEY, wave_id bigint NOT NULL, created_at timestamptz NOT NULL)'))
    with admitted(engine) as connection:
        assert attempt.install(connection)=={'installed':True,'coverage':False}
        assert attempt.install(connection)=={'installed':True,'coverage':False}
        raw.enroll(connection,1,[('waves',22)])
    before1,before2=stamp(engine,1),stamp(engine,2)
    with engine.begin() as connection:
        connection.execute(text("INSERT INTO restore_attempts VALUES (1,11,'2026-01-01T00:00:00Z')"))
    with engine.connect() as connection:
        assert not raw.unchanged(connection,before1)
        assert raw.unchanged(connection,before2)
    acknowledge_fixture(engine,1)
    before1,before2=stamp(engine,1),stamp(engine,2)
    with engine.begin() as connection:
        connection.execute(text('UPDATE restore_attempts SET wave_id=22 WHERE id=1'))
    with engine.connect() as connection:
        assert not raw.unchanged(connection,before1) and not raw.unchanged(connection,before2)
    with admitted(engine) as connection:
        for source in (1,2):
            assert ('restore_attempts',1) in {(row['kind'],row['identity_id'])
                for row in raw.change_page(connection,source,lock=False)}
    acknowledge_fixture(engine,1);acknowledge_fixture(engine,2)
    before1,before2=stamp(engine,1),stamp(engine,2)
    with engine.begin() as connection:
        connection.execute(text("UPDATE restore_attempts SET created_at='2026-01-02T00:00:00Z' WHERE id=1"))
    with engine.connect() as connection:
        assert not raw.unchanged(connection,before1) and not raw.unchanged(connection,before2)
    acknowledge_fixture(engine,1);acknowledge_fixture(engine,2)
    before1,before2=stamp(engine,1),stamp(engine,2)
    with engine.begin() as connection:connection.execute(text('DELETE FROM restore_attempts WHERE id=1'))
    with engine.connect() as connection:
        assert not raw.unchanged(connection,before1) and not raw.unchanged(connection,before2)


def test_attempt_hook_notifies_wave_group_subscriber_without_exact_wave_subscription(model):
    engine,_=model
    with engine.begin() as connection:
        connection.execute(text('CREATE TABLE restore_attempts (id bigint PRIMARY KEY, wave_id bigint NOT NULL, created_at timestamptz NOT NULL)'))
    with admitted(engine) as connection:
        attempt.install(connection)
        raw.enroll(connection,3,[('wave-objects',11)])
    before=stamp(engine,3)
    with engine.begin() as connection:
        connection.execute(text("INSERT INTO restore_attempts VALUES (1,11,'2026-01-01T00:00:00Z')"))
    with admitted(engine) as connection:
        assert not raw.unchanged(connection,before)
        assert ('restore_attempts',1) in {(row['kind'],row['identity_id']) for row in raw.change_page(connection,3)}


def test_attempt_hook_is_explicit_and_preserves_unknown_trigger(model):
    engine,_=model
    with engine.begin() as connection:
        connection.execute(text('CREATE TABLE restore_attempts (id bigint PRIMARY KEY, wave_id bigint NOT NULL, created_at timestamptz NOT NULL)'))
        assert not attempt.ready(connection)
        with pytest.raises(raw.Unavailable,match='ADMISSION_REQUIRED'):attempt.install(connection)
    with admitted(engine) as connection:attempt.install(connection)
    with engine.begin() as connection:
        connection.execute(text('ALTER TABLE restore_attempts DISABLE TRIGGER console_board_attempt_epoch_v1'))
    with admitted(engine) as connection:
        assert not attempt.ready(connection)
        with pytest.raises(raw.Unavailable,match='UNKNOWN_HOOK_PRESERVED'):attempt.install(connection)
    with engine.connect() as connection:
        assert connection.scalar(text("SELECT tgenabled FROM pg_trigger WHERE tgrelid='restore_attempts'::regclass AND tgname='console_board_attempt_epoch_v1'"))=='D'


def test_attempt_hook_rejects_ambiguous_overloaded_function(model):
    engine,_=model
    with engine.begin() as connection:
        connection.execute(text('CREATE TABLE restore_attempts (id bigint PRIMARY KEY, wave_id bigint NOT NULL, created_at timestamptz NOT NULL)'))
    with admitted(engine) as connection:attempt.install(connection)
    with engine.begin() as connection:
        connection.execute(text("CREATE FUNCTION console_board_attempt_notify_v1(integer) RETURNS void LANGUAGE sql AS 'SELECT NULL::void'"))
    with admitted(engine) as connection:
        assert not attempt.ready(connection)
        with pytest.raises(raw.Unavailable,match='UNKNOWN_HOOK_PRESERVED'):attempt.install(connection)


def test_attempt_hook_rollback_and_missing_wave_fail_closed(model):
    engine,_=model
    with engine.begin() as connection:
        connection.execute(text('CREATE TABLE restore_attempts (id bigint PRIMARY KEY, wave_id bigint NOT NULL, created_at timestamptz NOT NULL)'))
    with admitted(engine) as connection:attempt.install(connection)
    before=stamp(engine,1)
    with engine.begin() as connection:
        nested=connection.begin_nested()
        connection.execute(text("INSERT INTO restore_attempts VALUES (1,11,'2026-01-01T00:00:00Z')"))
        nested.rollback()
        with pytest.raises(DBAPIError) as caught:
            with connection.begin_nested():
                connection.execute(text("INSERT INTO restore_attempts VALUES (2,999,'2026-01-01T00:00:00Z')"))
        assert getattr(caught.value.orig,'sqlstate',None)=='55000'
    with engine.connect() as connection:
        assert raw.unchanged(connection,before)
        assert connection.scalar(text('SELECT count(*) FROM restore_attempts'))==0


def test_attempt_receipt_is_preserved_when_hook_becomes_unavailable(model):
    engine,_=model
    with engine.begin() as connection:
        connection.execute(text('CREATE TABLE restore_attempts (id bigint PRIMARY KEY, wave_id bigint NOT NULL, created_at timestamptz NOT NULL)'))
    with admitted(engine) as connection:attempt.install(connection)
    with engine.begin() as connection:
        connection.execute(text("INSERT INTO restore_attempts VALUES (1,11,'2026-01-01T00:00:00Z')"))
    with admitted(engine) as connection:
        receipts=raw.change_page(connection,1,lock=False)
        native=next(row for row in receipts if row['kind']=='restore_attempts')
    with engine.begin() as connection:
        connection.execute(text('ALTER TABLE restore_attempts DISABLE TRIGGER console_board_attempt_epoch_v1'))
    with admitted(engine) as connection:
        with pytest.raises(raw.Unavailable,match='RECEIPT_INCOMPATIBLE'):
            raw.acknowledge(connection,[native])
        assert raw.pending(connection,1)


def test_attempt_hook_is_checked_once_per_batch_and_again_before_ack(model,monkeypatch):
    engine,_=model
    with engine.begin() as connection:
        connection.execute(text('CREATE TABLE restore_attempts (id bigint PRIMARY KEY, wave_id bigint NOT NULL, created_at timestamptz NOT NULL)'))
    with admitted(engine) as connection:attempt.install(connection)
    with engine.begin() as connection:
        connection.execute(text("INSERT INTO restore_attempts SELECT i,11,'2026-01-01T00:00:00Z'::timestamptz FROM generate_series(1,12) i"))
    checks=[];original=attempt.ready
    def checked(connection):
        checks.append(1)
        return original(connection)
    monkeypatch.setattr(attempt,'ready',checked)
    with admitted(engine) as connection:
        receipts=raw.change_page(connection,1,lock=False)
        assert len([row for row in receipts if row['kind']=='restore_attempts'])==12
        assert len(checks)==1
        assert raw.acknowledge(connection,receipts)['acknowledged']==len(receipts)
        assert len(checks)==2
        assert raw.change_page(connection,1)==[] and len(checks)==2


def test_old_attempt_receipt_cannot_ack_a_newer_committed_update(model):
    engine,_=model
    with engine.begin() as connection:
        connection.execute(text('CREATE TABLE restore_attempts (id bigint PRIMARY KEY, wave_id bigint NOT NULL, created_at timestamptz NOT NULL)'))
    with admitted(engine) as connection:attempt.install(connection)
    with engine.begin() as connection:
        connection.execute(text("INSERT INTO restore_attempts VALUES (1,11,'2026-01-01T00:00:00Z')"))
    with admitted(engine) as connection:
        old=raw.change_page(connection,1,lock=False)
        native=next(row for row in old if row['kind']=='restore_attempts')
    with engine.begin() as writer:
        writer.execute(text("UPDATE restore_attempts SET created_at='2026-01-02T00:00:00Z' WHERE id=1"))
    with admitted(engine) as connection:
        assert raw.acknowledge(connection,old)['acknowledged']==0
        current=raw.change_page(connection,1)
        newer=next(row for row in current if row['kind']=='restore_attempts')
        assert newer['cookie']!=native['cookie'] and newer['queue_seq']==native['queue_seq']
        assert raw.acknowledge(connection,current)['acknowledged']==len(current)
        assert not raw.pending(connection,1)


def test_quarantined_attempt_requires_compatible_hook_before_explicit_release(model):
    """A legacy-style held unknown receipt is not silently considered applied."""
    engine,_=model
    with engine.begin() as connection:
        connection.execute(text('CREATE TABLE restore_attempts (id bigint PRIMARY KEY, wave_id bigint NOT NULL, created_at timestamptz NOT NULL)'))
    with admitted(engine) as connection:attempt.install(connection)
    with engine.begin() as connection:
        connection.execute(text("INSERT INTO restore_attempts VALUES (1,11,'2026-01-01T00:00:00Z')"))
    with admitted(engine) as connection:
        original=next(row for row in raw.change_page(connection,1,lock=False) if row['kind']=='restore_attempts')
        assert raw.hold(connection,[original],reason='RECEIPT_INCOMPATIBLE')==1
        held=next(row for row in raw.change_page(connection,1,lock=False) if row['kind']=='restore_attempts')
        assert held['schedule_state']=='HELD' and raw.pending(connection,1)
    with engine.begin() as connection:
        connection.execute(text('ALTER TABLE restore_attempts DISABLE TRIGGER console_board_attempt_epoch_v1'))
    with admitted(engine) as connection:
        with pytest.raises(raw.Unavailable,match='RECEIPT_INCOMPATIBLE'):raw.release_held(connection,[held])
        assert raw.pending(connection,1)
    with engine.begin() as connection:
        connection.execute(text('ALTER TABLE restore_attempts ENABLE TRIGGER console_board_attempt_epoch_v1'))
    with admitted(engine) as connection:
        assert raw.release_held(connection,[held])=={'released':1,'matches':False}
        current=next(row for row in raw.change_page(connection,1,lock=False) if row['kind']=='restore_attempts')
        assert current['schedule_state']=='READY' and current['queue_seq']>held['queue_seq']
        assert raw.pending(connection,1)


def test_attempt_enrollment_replay_is_explicit_and_requires_live_hook(model):
    engine,_=model
    with engine.begin() as connection:
        connection.execute(text('CREATE TABLE restore_attempts (id bigint PRIMARY KEY, wave_id bigint NOT NULL, created_at timestamptz NOT NULL)'))
    dependencies=[('waves',22),('wave-objects',22)]
    identities=[('restore_attempts',91)]
    with admitted(engine) as connection:
        with pytest.raises(ValueError):raw.enroll_and_replay(connection,1,dependencies,identities)
        with pytest.raises(raw.Unavailable,match='ATTEMPT_HOOK_NOT_READY'):
            raw.enroll_and_replay(connection,1,dependencies,identities,experimental_attempts=True)
        assert not raw.pending(connection,1)
    with admitted(engine) as connection:
        attempt.install(connection)
        result=raw.enroll_and_replay(connection,1,dependencies,identities,experimental_attempts=True)
        assert result['replayed']==1 and result['matches'] is False
        assert ('restore_attempts',91) in {(row['kind'],row['identity_id']) for row in raw.change_page(connection,1)}


def test_late_attempt_enrollment_queues_native_replay_after_owner_ack(model):
    """ACK here is synthetic; a separate Root test must prove application."""
    engine,_=model
    with engine.begin() as connection:
        connection.execute(text('CREATE TABLE restore_attempts (id bigint PRIMARY KEY, wave_id bigint NOT NULL, created_at timestamptz NOT NULL)'))
    with admitted(engine) as connection:attempt.install(connection)
    before=stamp(engine,1)
    with engine.connect() as writer:
        transaction=writer.begin()
        writer.execute(text("INSERT INTO restore_attempts VALUES (91,22,'2026-01-01T00:00:00Z')"))
        with admitted(engine) as connection:
            with pytest.raises(DBAPIError) as caught:
                raw.enroll_and_replay(connection,1,[('waves',22),('wave-objects',22)],
                    [('restore_attempts',91)],experimental_attempts=True)
            assert getattr(caught.value.orig,'sqlstate',None)=='55P03'
        transaction.commit()
    acknowledge_fixture(engine,2)
    with engine.connect() as connection:
        assert raw.unchanged(connection,before) and not raw.pending(connection,1)
    with admitted(engine) as connection:
        result=raw.enroll_and_replay(connection,1,[('waves',22),('wave-objects',22)],
            [('restore_attempts',91)],experimental_attempts=True)
        assert result['replayed']==1 and result['matches'] is False
        assert ('restore_attempts',91) in {(row['kind'],row['identity_id']) for row in raw.change_page(connection,1)}
        assert raw.pending(connection,1)
