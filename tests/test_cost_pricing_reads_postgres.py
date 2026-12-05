"""Pricing readers work in real read-only transactions, including first use."""

from concurrent.futures import ThreadPoolExecutor
import os
import uuid

import pytest
from sqlalchemy import create_engine, event, func, insert, select, text
from sqlalchemy.engine import make_url
from sqlalchemy.orm import Session

from app import main,console_read_models as rm


@pytest.fixture
def pricing_postgres(monkeypatch):
    raw = os.getenv("RAIJIN_TEST_POSTGRES_URL")
    if not raw:
        pytest.skip("Set RAIJIN_TEST_POSTGRES_URL for isolated read-only pricing tests")
    url = make_url(raw)
    assert url.host in {"127.0.0.1", "localhost"} and url.database == "maintenance_test"
    # These isolated schemas now exercise the real Root as well as pricing.
    # Advisory locks are database-wide, not schema-local. Keep all connections
    # of one test on the same key without colliding with another test process.
    monkeypatch.setattr(rm,'LOCK_ID',uuid.uuid4().int % (2**63))
    schema = "pricing_reads_"+uuid.uuid4().hex[:12]
    admin = create_engine(url)
    with admin.begin() as connection:
        connection.execute(text(f'CREATE SCHEMA "{schema}"'))
    engine = create_engine(url, connect_args={"options": f"-c search_path={schema}"})
    try:
        with engine.begin() as connection:
            main.AwsConnection.__table__.create(connection)
            main.CostPricing.__table__.create(connection)
            connection.execute(insert(main.AwsConnection).values(id=1, label="local-pricing",
                secret_ocid="test-only", aws_account_id="123456789012", default_region="sa-east-1", control_bucket="test"))
        yield engine
    finally:
        engine.dispose()
        with admin.begin() as connection:
            connection.execute(text(f'DROP SCHEMA "{schema}" CASCADE'))
        admin.dispose()


@pytest.mark.parametrize("configured", [False, True])
def test_ten_concurrent_pricing_reads_use_only_select_in_readonly_transactions(pricing_postgres, configured):
    engine = pricing_postgres
    if configured:
        with engine.begin() as connection:
            connection.execute(insert(main.CostPricing).values(aws_connection_id=1, currency="EUR", reference="Saved rates"))

    def read(_identity):
        with engine.connect() as connection:
            transaction = connection.begin()
            connection.exec_driver_sql("SET TRANSACTION READ ONLY")
            statements = []
            def query(_connection, _cursor, statement, _parameters, _context, _many):
                statements.append(statement)
            event.listen(connection, "before_cursor_execute", query)
            with Session(bind=connection) as session:
                def reject_commit(_session):
                    raise AssertionError("GET tried to commit")
                event.listen(session, "before_commit", reject_commit)
                result = main.get_cost_pricing(1, session=session)
                assert not session.new and not session.dirty
            assert transaction.is_active
            transaction.rollback()
            assert len(statements) == 2
            assert all(statement.lstrip().upper().startswith("SELECT") for statement in statements)
            return result

    with ThreadPoolExecutor(max_workers=4) as executor:
        results = list(executor.map(read, range(10)))
    assert all(result == results[0] for result in results)
    assert results[0]["currency"] == ("EUR" if configured else "USD")
    assert (results[0]["updated_at"] is not None) == configured
    with engine.connect() as connection:
        assert connection.scalar(select(func.count()).select_from(main.CostPricing)) == int(configured)


def test_missing_operational_cost_settings_do_not_insert_defaults_in_a_read_only_transaction(pricing_postgres):
    from fastapi import HTTPException
    from sqlalchemy import inspect
    with pricing_postgres.begin() as connection:
        main.RuntimeSettings.__table__.create(connection)
    with pricing_postgres.connect() as connection:
        transaction = connection.begin()
        connection.exec_driver_sql('SET TRANSACTION READ ONLY')
        with Session(bind=connection, join_transaction_mode='rollback_only') as session:
            defaults = main.cost_settings_for_read(session)
            assert inspect(defaults).transient and defaults.id is None
            assert not defaults.cost_estimation_enabled and defaults.multipart_part_size_mib == 64
            with pytest.raises(HTTPException) as failed:
                main.get_wave_cost_estimate(999, session)
            assert failed.value.status_code == 409
            assert not session.new and not session.dirty
        assert transaction.is_active
        transaction.rollback()
    with pricing_postgres.connect() as connection:
        assert connection.scalar(select(func.count()).select_from(main.RuntimeSettings)) == 0
