from copy import deepcopy
from datetime import datetime, timedelta, timezone

import pytest
from sqlalchemy import create_engine, event, select

from app import console_flight_private_comparisons as comparisons
from app import console_flight_private_public as private_public
from app import console_flight_private_publications as publications
from app import console_flight_scope_builds as scopes
from app import console_read_models as rm
from app import console_source_raw_epochs as raw


NOW = datetime(2026, 12, 19, 18, tzinfo=timezone.utc)
CURRENT = {'tenant_id': 'tenant-a', 'generation': 'a' * 32, 'version': 11}
OWNER = {'generation': 'b' * 32, 'root_generation': 'a' * 32,
    'source_version': 11, 'scope_type': 'SOURCE', 'scope_id': 7,
    'state': 'DONE', 'phase': 'DONE', 'lane_state': 'DONE',
    'lane_generation': 'c' * 32,
    'membership': [{'wave_id': 70, 'source_id': 7}]}
CANDIDATE = {'waves': [], 'generated_at': NOW, 'truncated': False,
             'source_id': 7, 'project_id': None, 'source_name': 'source-a'}


def database(**options):
    engine = create_engine('sqlite+pysqlite:///:memory:', **options)
    with engine.begin() as connection:
        rm.metadata.create_all(connection)
        raw.metadata.create_all(connection)
        comparisons.install(connection)
        publications.install(connection)
        connection.execute(rm.control.insert().values(id=1,
            tenant_id=CURRENT['tenant_id'], capture_tenant_id=CURRENT['tenant_id'],
            capture_enabled=False, baseline_complete=True, state='SHADOW',
            generation=CURRENT['generation'], version=CURRENT['version'],
            updated_at=NOW, last_error_code=None, last_error_at=None,
            consecutive_failures=0))
    return engine


def patch_owner(monkeypatch, owner=None):
    value = dict(OWNER if owner is None else owner)
    monkeypatch.setattr(scopes, 'current',
                        lambda *_args, **_kwargs: dict(value))
    monkeypatch.setattr(scopes, '_get',
                        lambda *_args, **_kwargs: dict(value))


def receipt(position, *, state='MATCH', owner=None):
    owner = OWNER if owner is None else owner
    private_hash = f'{position + 1:064x}'
    legacy_hash = private_hash if state == 'MATCH' else f'{position + 101:064x}'
    return dict(tenant_id=CURRENT['tenant_id'],
        receipt_id=f'{position + 201:064x}', protocol=comparisons.PROTOCOL,
        root_generation=CURRENT['generation'],
        source_version=owner['source_version'], scope_type=owner['scope_type'],
        scope_id=owner['scope_id'], scope_generation=owner['generation'],
        lane_generation=owner['lane_generation'] or owner['generation'],
        state=state, private_sha256=private_hash,
        legacy_sha256=legacy_hash, private_bytes=100, legacy_bytes=100,
        difference_path=None if state == 'MATCH' else '/waves',
        compared_at=NOW + timedelta(seconds=position * 30))


def insert_matches(connection, count=3):
    connection.execute(comparisons.receipts.insert(),
                       [receipt(position) for position in range(count)])


def test_promotes_only_after_three_distinct_matches_spanning_one_minute(
        monkeypatch):
    engine = database(); patch_owner(monkeypatch)
    with engine.begin() as connection:
        connection.execute(comparisons.receipts.insert(),
                           [receipt(0), receipt(1)])
        with pytest.raises(raw.Unavailable, match='MATCHES_REQUIRED'):
            publications.promote(connection, CURRENT, source_id=7)
        connection.execute(comparisons.receipts.insert(), receipt(2))
        pointer = publications.promote(connection, CURRENT, source_id=7)
    assert pointer['scope_generation'] == OWNER['generation']
    assert pointer['material_generation'] == OWNER['lane_generation']
    assert pointer['match_count'] == 3
    assert (pointer['last_matched_at'] - pointer['first_matched_at']) \
        .total_seconds() == publications.MIN_MATCH_SPAN_SECONDS


def test_duplicate_or_too_close_matches_and_any_mismatch_block_promotion(
        monkeypatch):
    engine = database(); patch_owner(monkeypatch)
    with engine.begin() as connection:
        duplicate = [receipt(position) for position in range(3)]
        duplicate[1]['private_sha256'] = duplicate[0]['private_sha256']
        duplicate[1]['legacy_sha256'] = duplicate[0]['legacy_sha256']
        connection.execute(comparisons.receipts.insert(), duplicate)
        with pytest.raises(raw.Unavailable, match='MATCHES_REQUIRED'):
            publications.promote(connection, CURRENT, source_id=7)

    engine = database(); patch_owner(monkeypatch)
    with engine.begin() as connection:
        close = [receipt(position) for position in range(3)]
        close[1]['compared_at'] = NOW + timedelta(seconds=10)
        close[2]['compared_at'] = NOW + timedelta(seconds=20)
        connection.execute(comparisons.receipts.insert(), close)
        with pytest.raises(raw.Unavailable, match='MATCH_SPAN_REQUIRED'):
            publications.promote(connection, CURRENT, source_id=7)

    engine = database(); patch_owner(monkeypatch)
    with engine.begin() as connection:
        insert_matches(connection)
        connection.execute(comparisons.receipts.insert(),
                           receipt(3, state='MISMATCH'))
        with pytest.raises(raw.Unavailable, match='MISMATCH'):
            publications.promote(connection, CURRENT, source_id=7)


def test_protected_loader_rechecks_pointer_and_owner_without_operational_reads(
        monkeypatch):
    engine = database(); patch_owner(monkeypatch)
    monkeypatch.setattr(private_public, '_load_owner',
                        lambda *_args, **_kwargs: deepcopy(CANDIDATE))
    statements = []
    event.listen(engine, 'before_cursor_execute',
        lambda _c, _cursor, statement, _params, _context, _many:
        statements.append(statement.lower()))
    with engine.begin() as connection:
        insert_matches(connection)
        publications.promote(connection, CURRENT, source_id=7)
        result = publications.load(connection, CURRENT, now=NOW, source_id=7)
    assert result == CANDIDATE
    assert not any((' from waves ' in statement
                    or ' from objects ' in statement
                    or ' from transfer_queue_items ' in statement)
                   for statement in statements)


@pytest.mark.parametrize('members,truncated', [([], False), (OWNER['membership'], True)])
def test_legacy_global_pointer_cannot_bypass_active_page(monkeypatch, members, truncated):
    patch_owner(monkeypatch, dict(OWNER, scope_type='GLOBAL', scope_id=0, truncated=False))
    monkeypatch.setattr(scopes, '_members', lambda *_: (members, truncated))
    with pytest.raises(raw.Unavailable, match='SCOPE_CHANGED'):
        publications._owner(None, CURRENT, {})


def test_changed_owner_or_root_version_invalidates_pointer(monkeypatch):
    engine = database(); patch_owner(monkeypatch)
    monkeypatch.setattr(private_public, '_load_owner',
                        lambda *_args, **_kwargs: deepcopy(CANDIDATE))
    with engine.begin() as connection:
        insert_matches(connection)
        publications.promote(connection, CURRENT, source_id=7)
        changed = dict(OWNER, generation='d' * 32)
        patch_owner(monkeypatch, changed)
        with pytest.raises(raw.Unavailable, match='STALE'):
            publications.load(connection, CURRENT, now=NOW, source_id=7)
        patch_owner(monkeypatch)
        with pytest.raises(raw.Unavailable, match='PUBLICATION_STALE'):
            publications.load(connection, dict(CURRENT, version=12),
                              now=NOW, source_id=7)
        with pytest.raises(raw.Unavailable, match='PUBLICATION_INCOMPATIBLE'):
            publications.load(connection, dict(CURRENT, version=10),
                              now=NOW, source_id=7)


def test_corrupt_match_receipt_cannot_authorize_publication(monkeypatch):
    engine = database(); patch_owner(monkeypatch)
    with engine.begin() as connection:
        insert_matches(connection)
        connection.execute(comparisons.receipts.update().where(
            comparisons.receipts.c.receipt_id == receipt(1)['receipt_id'])
            .values(difference_path='/impossible'))
        with pytest.raises(raw.Unavailable,
                           match='COMPARISON_INCOMPATIBLE'):
            publications.promote(connection, CURRENT, source_id=7)


def test_requires_explicit_transaction_and_partial_storage_fails_closed(
        monkeypatch):
    engine = database(); patch_owner(monkeypatch)
    with engine.connect() as connection:
        with pytest.raises(RuntimeError, match='requires a transaction'):
            publications.promote(connection, CURRENT, source_id=7)

    with engine.begin() as connection:
        with pytest.raises(ValueError, match='Invalid private'):
            publications.promote(connection, CURRENT, source_id=7, run_id=8)

    engine = create_engine('sqlite+pysqlite:///:memory:')
    with engine.begin() as connection:
        publications.pointers.create(connection)
        next(iter(publications.pointers.indexes)).drop(connection)
        with pytest.raises(raw.Unavailable, match='STORAGE_INCOMPATIBLE'):
            publications.preflight(connection)


@pytest.mark.parametrize('inbox', ['tenant-a', 'stable'])
@pytest.mark.parametrize('kind', ['aws_connections', 'console_users', 'unknown_future_kind'])
def test_session_exception_is_read_only_and_checks_both_inboxes(monkeypatch, inbox, kind):
    engine = database()
    patch_owner(monkeypatch)
    with engine.begin() as connection:
        connection.execute(rm.control.update().values(capture_tenant_id='stable'))
        insert_matches(connection)
        publications.promote(connection, CURRENT, source_id=7)
        row = dict(tenant_id='stable', entity_type='console_sessions', entity_id=1,
                   bootstrap=False, queued_at=NOW, changed_at=NOW)
        connection.execute(rm.changes.insert().values(**row))
        with pytest.raises(raw.Unavailable, match='ROOT_PENDING'):
            publications.promote(connection, CURRENT, source_id=7)
        with pytest.raises(raw.Unavailable, match='ROOT_PENDING'):
            publications.authorized(connection, CURRENT, source_id=7)

        def change_during_load(*args, **kwargs):
            connection.execute(rm.changes.insert().values(
                {**row, 'tenant_id': inbox, 'entity_type': kind}))
            return CANDIDATE

        monkeypatch.setattr(private_public, '_load_owner', change_during_load)
        with pytest.raises(raw.Unavailable, match='ROOT_PENDING'):
            publications.load(connection, CURRENT, now=NOW, source_id=7)
        assert set(connection.scalars(select(rm.changes.c.entity_type))) == {'console_sessions', kind}


def test_pending_root_or_scope_raw_input_blocks_promotion_and_load(monkeypatch):
    engine = database(); patch_owner(monkeypatch)
    with engine.begin() as connection:
        insert_matches(connection)
        connection.execute(rm.changes.insert().values(
            tenant_id=CURRENT['tenant_id'], entity_type='tasks', entity_id=1,
            bootstrap=False, queued_at=NOW, changed_at=NOW, source_id=7,
            previous_source_id=None))
        with pytest.raises(raw.Unavailable, match='ROOT_PENDING'):
            publications.promote(connection, CURRENT, source_id=7)
        connection.execute(rm.changes.delete())
        connection.execute(raw.changes.insert().values(source_id=7,
            kind='tasks', identity_id=1, protocol=raw.VERSION,
            tracking='d' * 32, cookie='e' * 32, queue_seq=1,
            schedule_state='READY', hold_reason=None))
        with pytest.raises(raw.Unavailable, match='ORIGINAL_PENDING'):
            publications.promote(connection, CURRENT, source_id=7)
        connection.execute(raw.changes.delete())
        publications.promote(connection, CURRENT, source_id=7)
        connection.execute(raw.changes.insert().values(source_id=7,
            kind='restore_attempts', identity_id=2, protocol=raw.VERSION,
            tracking='d' * 32, cookie='f' * 32, queue_seq=2,
            schedule_state='READY', hold_reason=None))
        with pytest.raises(raw.Unavailable, match='ORIGINAL_PENDING'):
            publications.load(connection, CURRENT, now=NOW, source_id=7)


@pytest.mark.parametrize('change', [{'scope_type': 'PROJECT'}, {'scope_id': 8}])
def test_wrong_scope_owner_cannot_supply_material(monkeypatch, change):
    engine = database()
    patch_owner(monkeypatch)
    with engine.begin() as connection:
        insert_matches(connection)
        publications.promote(connection, CURRENT, source_id=7)
        patch_owner(monkeypatch, dict(OWNER, **change))
        with pytest.raises(raw.Unavailable, match='SCOPE_CHANGED'):
            publications.load(connection, CURRENT, now=NOW, source_id=7)


def test_later_mismatch_revokes_existing_pointer(monkeypatch):
    engine = database()
    patch_owner(monkeypatch)
    with engine.begin() as connection:
        insert_matches(connection)
        publications.promote(connection, CURRENT, source_id=7)
        connection.execute(comparisons.receipts.insert(), receipt(3, state='MISMATCH'))
        with pytest.raises(raw.Unavailable, match='PUBLICATION_UNAVAILABLE'):
            publications.load(connection, CURRENT, now=NOW, source_id=7)


def test_unrelated_raw_source_does_not_block_exact_source_pointer(monkeypatch):
    engine = database(); patch_owner(monkeypatch)
    monkeypatch.setattr(private_public, '_load_owner',
                        lambda *_args, **_kwargs: deepcopy(CANDIDATE))
    with engine.begin() as connection:
        insert_matches(connection)
        publications.promote(connection, CURRENT, source_id=7)
        connection.execute(raw.changes.insert().values(source_id=99,
            kind='tasks', identity_id=3, protocol=raw.VERSION,
            tracking='d' * 32, cookie='1' * 32, queue_seq=3,
            schedule_state='READY', hold_reason=None))
        assert publications.load(connection, CURRENT, now=NOW,
                                 source_id=7) == CANDIDATE


def test_change_arriving_during_material_load_is_rejected(monkeypatch):
    engine = database(); patch_owner(monkeypatch)
    with engine.begin() as connection:
        insert_matches(connection)
        publications.promote(connection, CURRENT, source_id=7)

        def change_during_load(active, *_args, **_kwargs):
            active.execute(raw.changes.insert().values(source_id=7,
                kind='tasks', identity_id=4, protocol=raw.VERSION,
                tracking='d' * 32, cookie='2' * 32, queue_seq=4,
                schedule_state='READY', hold_reason=None))
            return deepcopy(CANDIDATE)

        monkeypatch.setattr(private_public, '_load_owner', change_during_load)
        with pytest.raises(raw.Unavailable, match='ORIGINAL_PENDING'):
            publications.load(connection, CURRENT, now=NOW, source_id=7)


def test_freshness_coordination_is_constant_queries_not_one_per_source(
        monkeypatch):
    engine = database()
    owner = dict(OWNER, membership=[
        {'wave_id': 1_000 + source_id, 'source_id': source_id}
        for source_id in range(1, 101)
    ])
    patch_owner(monkeypatch, owner)
    statements = []
    event.listen(engine, 'before_cursor_execute',
        lambda _c, _cursor, statement, _params, _context, _many:
        statements.append(' '.join(statement.lower().split())))
    with engine.begin() as connection:
        insert_matches(connection)
        publications.promote(connection, CURRENT, source_id=7)
    # Promotion checks before and after the pointer write.  Each check uses
    # one Root inbox probe and one batched raw-source probe, independent of
    # the number of sources frozen in the owner.
    assert sum(' from console_read_changes ' in value
               for value in statements) == 2
    assert sum(' from console_source_raw_changes ' in value
               for value in statements) == 2
