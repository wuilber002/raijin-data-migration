import pytest
from sqlalchemy import create_engine, event, text
from sqlalchemy.orm import sessionmaker

from app import aws_region_catalog_store as store
from app.main import Base, Source
from app.production_migrations import PRODUCTION_SCHEMA_VERSION, ProductionMigrationError, migrate
from test_cost_pricing_reads_postgres import pricing_postgres


@pytest.mark.parametrize('backend', ['sqlite', 'postgres'])
def test_startup_never_infers_profiles_or_source_associations(monkeypatch, request, backend):
    from app import main
    engine = create_engine('sqlite:///:memory:') if backend == 'sqlite' else request.getfixturevalue('pricing_postgres')
    main.Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine, expire_on_commit=False)
    with Session.begin() as session:
        session.add(main.AwsConnection(id=2, label='legacy', secret_ocid='secret',
            aws_account_id='123456789012', default_region='us-east-1', control_bucket='control'))
        session.add_all([
            main.Source(id=1, name='source-a', s3_bucket='bucket-a', aws_region='us-east-1',
                aws_connection_id=2, destination_bucket='dest'),
            main.Source(id=2, name='source-b', s3_bucket='bucket-b', aws_region='sa-east-1',
                aws_connection_id=2, destination_bucket='dest'),
            main.AwsConnectionRegion(id=7, aws_connection_id=2, aws_region='sa-east-1',
                control_bucket='existing-control', active=True),
            main.SourcePrefix(id=1, source_id=1, prefix=''), main.SourcePrefix(id=2, source_id=2, prefix=''),
        ])
    monkeypatch.setattr(main, 'engine', engine)
    monkeypatch.setattr(main, 'SessionLocal', Session)
    monkeypatch.setattr(main.cloud_backend, 'readiness', lambda **_kwargs: None)
    monkeypatch.setattr(main, 'ensure_console_auth_bootstrap', lambda: None)
    monkeypatch.setattr(main, 'migrate_legacy_mfa_authenticators', lambda: None)
    monkeypatch.setattr(main, 'start_console_change_listener', lambda: None)
    monkeypatch.setattr(main, 'aws_secret_payload', lambda *_args: pytest.fail('Startup não deve ler secret AWS'))
    monkeypatch.setattr(main.aws_region_catalog, 'fetch_public_region_catalog',
        lambda: pytest.fail('Startup não deve consultar rede para inferir regiões'))
    main.create_schema()
    main.create_schema()
    with Session() as session:
        profiles = session.query(main.AwsConnectionRegion).all()
        sources = session.query(main.Source).order_by(main.Source.id).all()
        assert [(profile.id, profile.aws_region) for profile in profiles] == [(7, 'sa-east-1')]
        assert [source.aws_connection_region_id for source in sources] == [None, None]
        assert [source.aws_bucket_region for source in sources] == [None, None]
    if backend == 'sqlite': engine.dispose()


@pytest.mark.parametrize('backend', ['sqlite', 'postgres'])
def test_v125_installs_empty_catalog_without_modifying_sources_and_fails_closed(backend, request):
    engine = create_engine('sqlite://') if backend == 'sqlite' else request.getfixturevalue('pricing_postgres')
    assert migrate(engine, Base.metadata) == PRODUCTION_SCHEMA_VERSION
    with engine.begin() as connection:
        connection.execute(Source.__table__.insert().values(
            id=9001, name='preserved', s3_bucket='preserved-bucket', aws_region='sa-east-1', destination_bucket='dest'))
        store.catalog.drop(connection)
        connection.execute(text('DELETE FROM raijin_schema_revisions WHERE version>=125'))
    statements = []
    def capture(_connection, _cursor, sql, *_args):
        statements.append(' '.join(sql.lower().split()))
    event.listen(engine, 'before_cursor_execute', capture)
    try:
        assert migrate(engine, Base.metadata) == PRODUCTION_SCHEMA_VERSION
    finally:
        event.remove(engine, 'before_cursor_execute', capture)
    assert not any(sql.startswith(('update sources ', 'delete from sources ', 'insert into sources '))
                   or ' from sources' in sql for sql in statements)
    with engine.begin() as connection:
        assert store.get(connection)['regions'] == []
        assert connection.execute(text('SELECT aws_region FROM sources WHERE id=9001')).scalar_one() == 'sa-east-1'
        store.catalog.drop(connection)
    with pytest.raises(ProductionMigrationError, match='catalog schema'):
        migrate(engine, Base.metadata)
    if backend == 'sqlite': engine.dispose()
