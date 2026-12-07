"""Exercise CSV HTTP streaming against PostgreSQL, not a mocked browser body."""
import pytest
from sqlalchemy import create_engine, select, text
from sqlalchemy.orm import sessionmaker

from test_maintenance_http import client_for, http_runtime
from test_restored_transfer_priority import session
from test_import_missing_reports_http import test_complete_download_and_owner_consent_are_mandatory_and_auditable as complete_flow
from test_import_missing_reports_http import setup_source
from app import main as m, import_missing_reports as reports


def install_runtime(engine,original_engine,monkeypatch):
    with original_engine.connect() as original, engine.begin() as target:
        for model in (m.RuntimeSettings, m.ConsoleUser, m.ConsoleSession):
            table=model.__table__
            rows=[dict(row) for row in original.execute(select(table)).mappings()]
            target.execute(table.insert(),rows)
    monkeypatch.setattr(m,'SessionLocal',sessionmaker(bind=engine,expire_on_commit=False))


@pytest.mark.parametrize('pool_size',[1,5])
def test_postgres_csv_delivery_and_mandatory_consent(session, http_runtime, monkeypatch,pool_size):
    if session.bind.dialect.name != "postgresql":
        pytest.skip("PostgreSQL-specific HTTP regression")
    schema=session.scalar(text('SELECT current_schema()'));session.rollback()
    engine=create_engine(session.bind.url,connect_args={'options':f'-c search_path={schema}'},
                         pool_size=pool_size,max_overflow=0,pool_timeout=.3)
    try:
        install_runtime(engine,http_runtime[0],monkeypatch)
        complete_flow((engine, http_runtime[1]), monkeypatch)
    finally:
        engine.dispose()


def test_download_finishes_while_pipeline_holds_source_lock(session,http_runtime,monkeypatch):
    """Production trace: delivered() FOR UPDATE sources hit lock_timeout."""
    if session.bind.dialect.name!='postgresql':
        pytest.skip('PostgreSQL row-lock regression')
    install_runtime(session.bind,http_runtime[0],monkeypatch)
    source,body=setup_source(monkeypatch)
    owner=client_for('OPERATOR');base=f'/api/sources/{source}/waves'
    report=owner.post(f'{base}/import-pipeline/missing-report',json=body).json()
    consent={**body,'missing_report_id':report['report_id'],'accept_missing':True}
    confirm=f"{base}/import-pipeline/missing-reports/{report['report_id']}/confirm"
    with session.bind.begin() as pipeline:
        pipeline.execute(select(m.Source.id).where(m.Source.id==source).with_for_update())
        # Production's 3 s lock timeout also bounds this regression if it fails.
        response=owner.get(report['download_url'])
        assert response.status_code==200
        assert len(response.content)==report['csv_size_bytes']
        with m.SessionLocal() as current:
            row=current.execute(select(reports.reports).where(reports.reports.c.id==report['report_id'])).mappings().one()
            assert row['delivered_at'] and not row['confirmed_at']
            audit=current.scalar(select(m.Event).where(m.Event.kind=='IMPORT_MISSING_CSV_DELIVERED'))
            import json
            evidence=json.loads(audit.message)
            assert evidence['source_id']==source and evidence['report_id']==report['report_id']
            assert evidence['csv_sha256']==row['csv_hash']
        assert owner.post(confirm,json=consent).status_code==409
    assert owner.post(confirm,json=consent).status_code==200
    assert owner.post(f'{base}/import-pipeline',json=consent).status_code==201
