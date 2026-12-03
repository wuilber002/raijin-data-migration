"""Pricing reads never persist defaults or mark a view as a price update."""

from contextlib import contextmanager

import pytest
from fastapi import HTTPException
from sqlalchemy import BigInteger, create_engine, event, func, inspect, select
from sqlalchemy.ext.compiler import compiles
from sqlalchemy.orm import Session

from app import main


@compiles(BigInteger, "sqlite")
def sqlite_bigint(_type, _compiler, **_kwargs):
    return "INTEGER"


@pytest.fixture
def db():
    engine = create_engine("sqlite+pysqlite:///:memory:")
    main.Base.metadata.create_all(engine)
    with Session(engine) as session:
        session.add(main.AwsConnection(id=1, label="pricing-test", secret_ocid="local-test-secret",
            aws_account_id="123456789012", default_region="sa-east-1", control_bucket="control"))
        session.add(main.RuntimeSettings(id=1, cost_estimation_enabled=True))
        session.commit()
        yield session
    engine.dispose()


@contextmanager
def reads_only(session):
    statements, commits = [], []
    def query(_conn, _cursor, statement, _parameters, _context, _many):
        statements.append(statement)
    def commit(_session):
        commits.append(True)
    event.listen(session.bind, "before_cursor_execute", query)
    event.listen(session, "after_commit", commit)
    try:
        yield statements
    finally:
        event.remove(session.bind, "before_cursor_execute", query)
        event.remove(session, "after_commit", commit)
    assert not commits
    assert all(statement.lstrip().upper().startswith("SELECT") for statement in statements), statements
    assert not session.new and not session.dirty and not session.deleted


def test_first_pricing_get_returns_defaults_without_insert_flush_or_commit(db):
    with reads_only(db) as queries:
        first = main.get_cost_pricing(1, session=db)
        second = main.get_cost_pricing(1, session=db)
    assert first == second
    assert first["currency"] == "USD" and first["expected_restore_poll_cycles"] == 24
    assert first["include_aws_transfer_out"] is True and first["include_oci_costs"] is True
    assert first["reference"] == "" and first["updated_at"] is None
    assert all(first[field] is None for field in main.PRICING_RATE_FIELDS)
    assert len(queries) <= 4  # two small indexed identity reads per call
    db.commit()
    assert db.scalar(select(func.count()).select_from(main.CostPricing)) == 0


def test_default_model_remains_transient_and_does_not_invent_identity_or_time(db):
    with reads_only(db):
        pricing = main.pricing_for_read(db, 1)
    assert inspect(pricing).transient
    assert pricing.id is None and pricing.updated_at is None
    for name, value in main.CostPricingUpdate().model_dump().items():
        assert getattr(pricing, name) == value


def test_missing_cost_settings_use_only_transient_authoritative_defaults(db):
    db.delete(db.get(main.RuntimeSettings, 1))
    db.commit()
    with reads_only(db):
        settings = main.cost_settings_for_read(db)
        assert inspect(settings).transient and settings.id is None
        fields = ('cost_estimation_enabled', 'multipart_part_size_mib', 'preserve_s3_tags', 'cost_include_aws_transfer_out')
        assert {name:getattr(settings, name) for name in fields} == {
            name:main.RuntimeSettings.__table__.c[name].default.arg for name in fields}
        assert settings.cost_estimation_enabled is False
        with pytest.raises(HTTPException) as failed:
            main.get_wave_cost_estimate(123, db)
        assert failed.value.status_code == 409
    assert db.get(main.RuntimeSettings, 1) is None


def test_put_still_persists_explicit_configuration_and_read_preserves_units(db):
    submitted = main.CostPricingUpdate(currency="BRL", reference="operator contract",
        expected_restore_poll_cycles=6, include_aws_transfer_out=False, aws_transfer_out_usd_per_gib=0.09)
    updated = main.update_cost_pricing(1, submitted, session=db)
    assert updated["updated_at"] is not None
    with reads_only(db):
        actual = main.get_cost_pricing(1, session=db)
    assert actual == updated
    assert actual["aws_transfer_out_usd_per_gib"] == pytest.approx(0.09)
    assert db.scalar(select(func.count()).select_from(main.CostPricing)) == 1
    assert db.scalar(select(func.count()).select_from(main.Event).where(main.Event.kind == "COST_PRICING_UPDATED")) == 1


def test_pricing_get_does_not_seed_an_unknown_connection(db):
    with pytest.raises(HTTPException) as failure:
        main.get_cost_pricing(999, session=db)
    assert failure.value.status_code == 404
    assert db.scalar(select(func.count()).select_from(main.CostPricing)) == 0


@pytest.mark.parametrize("configured", [False, True])
def test_wave_estimate_uses_read_only_prices_without_creating_defaults(db, configured):
    db.add(main.Source(id=1, name="source", s3_bucket="bucket", aws_region="sa-east-1",
        destination_bucket="dest", aws_connection_id=1))
    db.add(main.Wave(id=1, source_id=1, name="wave", max_bytes=1024**3, restore_tier="BULK", restore_days=3))
    db.add(main.ObjectRecord(id=1, source_id=1, wave_id=1, object_key="archive", size_bytes=1024**3,
        storage_class="DEEP_ARCHIVE", state=main.ObjectState.DISCOVERED))
    if configured:
        db.add(main.CostPricing(aws_connection_id=1, expected_restore_poll_cycles=8,
            aws_s3_get_usd_per_1000=1, include_oci_costs=False))
    db.commit()
    with reads_only(db):
        report = main.wave_cost_estimate(db, db.get(main.Wave, 1))
    assert report["quantities"]["archive_objects"] == 1
    assert report["quantities"]["estimated_poll_cycles"] == (8 if configured else 24)
    assert (report["pricing_updated_at"] is not None) == configured
    assert db.scalar(select(func.count()).select_from(main.CostPricing)) == int(configured)
