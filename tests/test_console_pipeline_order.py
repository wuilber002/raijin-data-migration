"""Sequential configuration heads, including inherited recovery positions."""
import json

import pytest
from sqlalchemy import BigInteger, Boolean, Integer, String, create_engine, event, inspect, text
from sqlalchemy.orm import DeclarativeBase, Mapped, Session, mapped_column

from app import console_pipeline_order as order
from test_cost_pricing_reads_postgres import pricing_postgres


class Base(DeclarativeBase):
    pass


class Run(Base):
    __tablename__ = 'dynamic_pipeline_runs'
    id: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    source_id: Mapped[int] = mapped_column(Integer)
    queue_position: Mapped[int] = mapped_column(BigInteger, default=0)
    status: Mapped[str] = mapped_column(String(24))
    scheduled_restores: Mapped[bool] = mapped_column(Boolean)


@pytest.fixture(params=['sqlite', 'postgresql'])
def database(request):
    engine = (create_engine('sqlite+pysqlite:///:memory:') if request.param == 'sqlite'
              else request.getfixturevalue('pricing_postgres'))
    Base.metadata.create_all(engine)
    with engine.begin() as connection:
        order.install(connection, Base.metadata)
        order.install(connection, Base.metadata)
        names = ({row[1] for row in connection.exec_driver_sql("PRAGMA index_list('dynamic_pipeline_runs')")}
                 if engine.dialect.name == 'sqlite' else
                 {index['name'] for index in inspect(connection).get_indexes(Run.__tablename__)})
        assert set(order.NAMES) <= names
        connection.execute(Run.__table__.insert(), [
            dict(id=1, source_id=1, queue_position=0, status='HISTORICAL', scheduled_restores=True),
            dict(id=10, source_id=1, queue_position=0, status='SCHEDULED', scheduled_restores=True),
            dict(id=20, source_id=1, queue_position=0, status='SCHEDULED', scheduled_restores=True),
            # A recovery clone must execute ahead of the later configuration.
            dict(id=30, source_id=1, queue_position=1, status='IN_PROGRESS', scheduled_restores=True),
            dict(id=40, source_id=1, queue_position=0, status='COMPLETED', scheduled_restores=True),
            dict(id=50, source_id=2, queue_position=1, status='IN_PROGRESS', scheduled_restores=True),
            dict(id=60, source_id=1, queue_position=0, status='PLANNED', scheduled_restores=False),
        ])
    yield engine
    if request.param == 'sqlite':
        engine.dispose()


def test_heads_use_effective_position_source_and_terminal_filters(database):
    with Session(database) as session:
        assert order.head(session, Run, 1, only_active=True).id == 30
        assert order.head(session, Run, 1).id == 60
        assert order.head(session, Run, 2, only_active=True).id == 50
        assert order.head(session, Run, 999, only_active=True) is None
        session.execute(text("UPDATE dynamic_pipeline_runs SET status='COMPLETED' WHERE id=30"))
        assert order.head(session, Run, 1, only_active=True).id == 10
        session.execute(text("UPDATE dynamic_pipeline_runs SET status='COMPLETED' WHERE source_id=1"))
        assert order.head(session, Run, 1, only_active=True) is None


def test_repeated_install_emits_no_ddl_or_domain_read(database):
    statements=[]
    def record(_c,_cu,sql,*_a):
        statements.append(' '.join(sql.lower().split()))
    event.listen(database,'before_cursor_execute',record)
    try:
        with database.begin() as connection:
            order.install(connection,Base.metadata)
            order.install(connection,Base.metadata)
    finally:
        event.remove(database,'before_cursor_execute',record)
    assert not any(sql.startswith(('create ','alter ','insert ','update ','delete '))
        or ' from dynamic_pipeline_runs' in sql for sql in statements),statements


@pytest.mark.parametrize('source,active', [(True, False), (0, False), (-1, False), ('1', False),
                                         (2**63, False), (1, 1), (1, 'yes')])
def test_lookup_rejects_non_exact_scope_before_sql(source, active):
    class NoSQL:
        def scalar(self, *_a, **_k):
            pytest.fail('Invalid metadata scope must not query')
    with pytest.raises(ValueError):
        order.head(NoSQL(), Run, source, only_active=active)


def test_postgres_generic_plans_use_ordered_indexes_without_history_sort(pricing_postgres):
    engine = pricing_postgres
    Base.metadata.create_all(engine)
    with engine.begin() as connection:
        order.install(connection, Base.metadata)
        connection.execute(text("""
            INSERT INTO dynamic_pipeline_runs(id,source_id,queue_position,status,scheduled_restores)
            SELECT n,1,0,'COMPLETED',true FROM generate_series(1,20000) AS n
        """))
        connection.execute(Run.__table__.insert(), [
            dict(id=20001, source_id=1, queue_position=1, status='IN_PROGRESS', scheduled_restores=True),
            dict(id=20002, source_id=1, queue_position=2, status='SCHEDULED', scheduled_restores=True),
        ])
        connection.exec_driver_sql('ANALYZE dynamic_pipeline_runs')
        connection.exec_driver_sql('SET LOCAL plan_cache_mode=force_generic_plan')
        for only_active, expected_index in ((False, order.NAMES[0]), (True, order.NAMES[1])):
            statements = []
            def record(_c, _cu, sql, parameters, *_a):
                if sql.lstrip().lower().startswith('select dynamic_pipeline_runs.'):
                    statements.append((sql, parameters))
            event.listen(connection, 'before_cursor_execute', record)
            try:
                with Session(bind=connection) as session:
                    row = order.head(session, Run, 1, only_active=only_active)
                    assert row.id == (20001 if only_active else 20000)
            finally:
                event.remove(connection, 'before_cursor_execute', record)
            assert len(statements) == 1
            sql, parameters = statements[0]
            # Match the actual emitted query, not a hand-written lookalike.
            # PREPARE pins only the source/limit parameters; ordering and
            # predicate constants must remain literal for the partial index.
            for index, name in enumerate(parameters, 1):
                sql = sql.replace('%(' + name + ')s', '$' + str(index))
            statement = 'pipeline_active' if only_active else 'pipeline_latest'
            connection.exec_driver_sql('PREPARE ' + statement + '(bigint,bigint) AS ' + sql)
            result = connection.exec_driver_sql('EXPLAIN (ANALYZE,FORMAT JSON) EXECUTE ' + statement + '(1,1)').scalar_one()
            plan = json.loads(result) if isinstance(result, str) else result
            nodes = []
            def walk(node):
                nodes.append(node)
                for child in node.get('Plans', []):
                    walk(child)
            walk(plan[0]['Plan'])
            assert not any(node['Node Type'] in {'Seq Scan', 'Sort', 'Incremental Sort'} for node in nodes), plan
            assert any(node.get('Index Name') == expected_index for node in nodes), plan
            assert max(node.get('Actual Rows', 0) for node in nodes) <= 1
