"""Compare the private curve with actual legacy SQL and admitted text capture."""
from uuid import uuid4

from sqlalchemy import update
from sqlalchemy.orm import Session

from app import main, console_read_models as rm, console_completion_texts as texts
from app import console_source_completion_builds as builds, console_completion_windows as windows
from test_console_completion_geometry import report_model, cost_model, pricing_postgres, prepared_geometry, root
from test_console_read_models import settle
from test_console_source_completion_builds import drive as drive_build
from test_console_source_completion_curve import decision, drive, full_curve


def test_real_root_and_canonical_normalizer_match_the_actual_native_curve_after_mutation(report_model, monkeypatch):
    # Concurrent test suites share a DB but isolate schemas. PostgreSQL advisory
    # keys are DB-wide, so this fixture must not contend with another schema.
    monkeypatch.setattr(texts, 'LOCK_ID', uuid4().int % 2**63)
    count = 122
    with Session(report_model) as session:
        for identity in range(1, count+1):
            row = session.get(main.TransferDispatchBatch, identity)
            if row is None:
                row = main.TransferDispatchBatch(id=identity, source_id=1, wave_id=1)
                session.add(row)
            for name, value in dict(decision(identity-1), wave_id=1).items():
                if name == 'observed_per_raiju_mbps' and value is None: value = 0.
                setattr(row, name, value)
        session.commit()
    settle(report_model)
    # Only sampled rows and the terminal tuple need curve texts. Non-sampled
    # originals are deliberately not normalized, proving no per-GET fallback.
    selected = set(range(1, count+1, 2)) | {count}
    for identity in sorted(selected):
        assert texts.normalize(report_model, identity, budget_seconds=30)['state'] == 'NORMALIZED'
    settle(report_model)
    with Session(report_model) as session:
        native = main.source_completion_statistics(session, session.get(main.Source, 1), completed=True)['autoscaling']['curve']
        native = [dict(point, at=windows._time(point['at'])) for point in native]
    with root(report_model) as (connection, current): generation = builds.begin(connection, current, 1)['generation']
    with report_model.begin() as connection:
        connection.execute(update(main.TransferDispatchBatch).where(main.TransferDispatchBatch.id == 1).values(
            worker_target=999, host_capacity_reason='later host', autoscale_reason='later decision'))
    texts.normalize(report_model, 1, budget_seconds=30)
    settle(report_model)
    if report_model.dialect.name == 'postgresql': report_model.dispose()
    drive_build(report_model, generation, limit=64)
    drive(report_model, generation, limit=11)
    assert full_curve(report_model, generation) == native
    with report_model.connect() as connection:
        job = builds._get(connection, rm.state(connection), generation)
        assert job['phase'] == 'COMPLETION_DOCUMENT' and job['state'] == 'BUILDING'
