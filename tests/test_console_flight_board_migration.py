"""v110 requests bounded replay only; it never scans or enables a reader."""
import pytest
from sqlalchemy import create_engine, event, select, text, update

from app import main, console_read_models as rm, console_flight_board_inputs as board, console_read_panels as panels
from app.production_migrations import migrate, PRODUCTION_SCHEMA_VERSION, ProductionMigrationError
from test_cost_pricing_reads_postgres import pricing_postgres


@pytest.mark.parametrize('backend', ['sqlite', 'postgres'])
def test_v110_preserves_receipts_controls_and_requests_only_bounded_replay(request, backend, monkeypatch):
    engine = create_engine('sqlite+pysqlite:///:memory:') if backend=='sqlite' else request.getfixturevalue('pricing_postgres')
    assert migrate(engine, main.Base.metadata)==PRODUCTION_SCHEMA_VERSION
    with engine.begin() as connection:
        connection.execute(text('DELETE FROM raijin_schema_revisions WHERE version>=110'))
        for column in ('board_cursor','board_done'):
            connection.execute(text('ALTER TABLE console_read_panel_bootstrap DROP COLUMN '+column))
        current = rm.state(connection)
        connection.execute(update(rm.control).where(rm.control.c.id==1).values(capture_enabled=True))
        connection.execute(rm.facts.checkpoint.insert(), [dict(tenant_id=current['tenant_id'],
            entity_type=kind, cursor_id=777, done=True) for kind in ('objects','waves')])
        connection.execute(rm.facts.panel_bootstrap.insert().values(tenant_id=current['tenant_id'],
            source_cursor=10, project_cursor=11, sources_done=True, projects_done=True,
            wave_cursor=12, waves_done=True))
        history = list(connection.execute(text('SELECT version,description,checksum FROM raijin_schema_revisions ORDER BY version')))
        controls = list(connection.execute(select(rm.control))); flags = list(connection.execute(select(rm.routes)))
    # Check the pre-131 boundary separately: DTO replay deliberately reopens
    # wave metadata for active capture, never the object inventory.
    from app import console_flight_dto_inputs as dto
    from test_console_flight_capacity_inputs_migration import without_runtime_capture_ddl
    prepare = dto.prepare_upgrade
    wave_progress = []
    def observe(connection, *args, **kwargs):
        wave_progress.append(connection.execute(select(rm.facts.checkpoint.c.cursor_id,
            rm.facts.checkpoint.c.done).where(rm.facts.checkpoint.c.entity_type=='waves')).one())
        return prepare(connection, *args, **kwargs)
    monkeypatch.setattr(dto, 'prepare_upgrade', observe)
    statements = []
    def guard(_c, _cursor, statement, *_args): statements.append(' '.join(statement.lower().split()))
    event.listen(engine, 'before_cursor_execute', guard)
    try: assert migrate(engine, main.Base.metadata)==PRODUCTION_SCHEMA_VERSION
    finally: event.remove(engine, 'before_cursor_execute', guard)
    with engine.connect() as connection:
        assert list(connection.execute(text('SELECT version,description,checksum FROM raijin_schema_revisions WHERE version<110 ORDER BY version'))) == history
        assert list(connection.execute(select(rm.control)))==controls
        assert list(connection.execute(select(rm.routes)))==flags
        assert connection.execute(select(rm.snapshots)).first() is None
        checkpoints = {row['entity_type']:(row['cursor_id'],row['done']) for row in connection.execute(select(rm.facts.checkpoint)).mappings()}
        assert wave_progress[0] == (777, True)
        assert checkpoints==dict(objects=(777,True),waves=(0,False),runtime_lane_measurements=(0,True),
                                 **{'lane-tier-v1': (0, False)})
        row=connection.execute(select(rm.facts.panel_bootstrap)).mappings().one()
        assert (row['source_cursor'],row['project_cursor'],row['sources_done'],row['projects_done'])==(10,0,True,False)
        assert (row['wave_cursor'],row['waves_done'])==(0,False)
        assert (row['board_cursor'],row['board_done'])==(0,False)
        job=connection.execute(select(rm.facts.panel_jobs).where(rm.facts.panel_jobs.c.family==board.REPLAY)).mappings().one()
        assert job['scope_id']==0 and job['attempts']==0
        assert board.FAMILY not in panels.READERS
    changes=without_runtime_capture_ddl([sql for sql in statements if sql.startswith(('create ', 'alter ', 'drop '))])
    assert len(changes)==2 and all(sql.startswith('alter table console_read_panel_bootstrap add column board_') for sql in changes)
    assert not any('from objects' in sql or 'join objects' in sql or 'update objects' in sql
                   or 'from console_read_contributions' in sql for sql in statements)
    # Idempotence cannot reset later Root progress a second time.
    with engine.begin() as connection:
        connection.execute(update(rm.facts.checkpoint).where(rm.facts.checkpoint.c.entity_type=='objects')
            .values(cursor_id=99))
        connection.execute(update(rm.facts.panel_bootstrap).values(board_cursor=99))
    assert migrate(engine, main.Base.metadata)==PRODUCTION_SCHEMA_VERSION
    with engine.connect() as connection:
        assert connection.scalar(select(rm.facts.checkpoint.c.cursor_id).where(rm.facts.checkpoint.c.entity_type=='objects'))==99
        assert connection.scalar(select(rm.facts.panel_bootstrap.c.board_cursor))==99


@pytest.mark.parametrize('backend',['sqlite','postgres'])
def test_receipted_missing_cursor_is_rejected_before_any_ddl(request,backend):
    engine=create_engine('sqlite+pysqlite:///:memory:') if backend=='sqlite' else request.getfixturevalue('pricing_postgres')
    migrate(engine,main.Base.metadata)
    with engine.begin() as connection:
        connection.execute(text('ALTER TABLE console_read_panel_bootstrap DROP COLUMN board_cursor'))
    statements=[]
    def record(_c,_cursor,statement,*_args):statements.append(' '.join(statement.lower().split()))
    event.listen(engine,'before_cursor_execute',record)
    try:
        with pytest.raises(ProductionMigrationError,match='Flight board replay'):
            migrate(engine,main.Base.metadata)
    finally:event.remove(engine,'before_cursor_execute',record)
    assert not any(sql.startswith(('create ','alter ','drop ','insert ','update ','delete ')) for sql in statements)


@pytest.mark.parametrize('backend', ['sqlite', 'postgres'])
def test_v111_and_later_replay_only_metadata_and_preserve_object_progress(request, backend):
    engine = create_engine('sqlite+pysqlite:///:memory:') if backend=='sqlite' else request.getfixturevalue('pricing_postgres')
    migrate(engine, main.Base.metadata)
    with engine.begin() as connection:
        connection.execute(text('DELETE FROM raijin_schema_revisions WHERE version>=111'))
        for column in ('board_attempt_cursor','board_attempt_done'):
            connection.execute(text('ALTER TABLE console_read_panel_bootstrap DROP COLUMN '+column))
        current=rm.state(connection)
        connection.execute(update(rm.control).where(rm.control.c.id==1).values(capture_enabled=True))
        connection.execute(rm.facts.panel_bootstrap.insert().values(tenant_id=current['tenant_id'],source_cursor=10,
            project_cursor=11,sources_done=True,projects_done=True,wave_cursor=12,waves_done=True,
            board_cursor=7654322,board_done=True))
        connection.execute(rm.facts.checkpoint.insert().values(tenant_id=current['tenant_id'],entity_type='objects',cursor_id=7654322,done=True))
        history=list(connection.execute(text('SELECT version,description,checksum FROM raijin_schema_revisions ORDER BY version')))
        controls=list(connection.execute(select(rm.control))); flags=list(connection.execute(select(rm.routes)))
    statements=[]
    def capture(_c,_cursor,sql,*_args): statements.append(' '.join(sql.lower().split()))
    event.listen(engine,'before_cursor_execute',capture)
    try: assert migrate(engine,main.Base.metadata)==PRODUCTION_SCHEMA_VERSION
    finally: event.remove(engine,'before_cursor_execute',capture)
    from test_console_flight_capacity_inputs_migration import without_runtime_capture_ddl
    ddl=without_runtime_capture_ddl([sql for sql in statements if sql.startswith(('create ','alter ','drop '))])
    assert len(ddl)==2 and all(sql.startswith('alter table console_read_panel_bootstrap add column board_attempt_') for sql in ddl)
    assert not any('from objects' in sql or 'from restore_attempts' in sql or 'from console_read_contributions' in sql
        for sql in statements)
    # Later DTO revisions may update only explicitly scoped metadata cursors.
    for sql in statements:
        if sql.startswith('update console_read_facts_bootstrap'):
            assert 'tenant_id in (' in sql and 'entity_type in (' in sql
    with engine.connect() as connection:
        assert list(connection.execute(text('SELECT version,description,checksum FROM raijin_schema_revisions WHERE version<111 ORDER BY version')))==history
        assert list(connection.execute(select(rm.control)))==controls
        assert list(connection.execute(select(rm.routes)))==flags
        row=connection.execute(select(rm.facts.panel_bootstrap)).mappings().one()
        assert (row['board_cursor'],row['board_done'])==(7654322,True)
        assert (row['board_attempt_cursor'],row['board_attempt_done'])==(0,False)
        assert connection.execute(select(rm.facts.checkpoint.c.cursor_id,rm.facts.checkpoint.c.done)
            .where(rm.facts.checkpoint.c.entity_type=='objects')).one()==(7654322,True)
        assert set(connection.execute(select(rm.facts.panel_jobs.c.family)).scalars())=={
            board.ATTEMPT_REPLAY, board.REPLAYS['transfer_lane_segments'][2],board.REPLAYS['transfer_queue_items'][2],rm.flight_capacity_inputs.FAMILY,'transfer-queue'}
    with engine.begin() as connection:
        connection.execute(update(rm.facts.panel_bootstrap).values(board_attempt_cursor=99))
    migrate(engine,main.Base.metadata)
    with engine.connect() as connection:
        assert connection.scalar(select(rm.facts.panel_bootstrap.c.board_attempt_cursor))==99


@pytest.mark.parametrize('backend',['sqlite','postgres'])
def test_receipted_attempt_cursor_missing_is_rejected_before_repair(request,backend):
    engine=create_engine('sqlite+pysqlite:///:memory:') if backend=='sqlite' else request.getfixturevalue('pricing_postgres')
    migrate(engine,main.Base.metadata)
    with engine.begin() as connection:
        connection.execute(text('ALTER TABLE console_read_panel_bootstrap DROP COLUMN board_attempt_cursor'))
    statements=[]
    def capture(_c,_cursor,sql,*_args): statements.append(' '.join(sql.lower().split()))
    event.listen(engine,'before_cursor_execute',capture)
    try:
        with pytest.raises(ProductionMigrationError,match='Flight board replay'):
            migrate(engine,main.Base.metadata)
    finally: event.remove(engine,'before_cursor_execute',capture)
    assert not any(sql.startswith(('create ','alter ','drop ','insert ','update ','delete ')) for sql in statements)
