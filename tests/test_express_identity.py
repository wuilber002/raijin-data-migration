"""P0 ownership is independent of queue score, available grants and status."""
from sqlalchemy import event

from test_restored_transfer_priority import queued, session
from app import express_identity, express_priority, main


def test_mixed_priority_snapshot_uses_one_query_and_never_mutates_publications(session):
    source, normal, *_ = queued(session, "P0-by-name-only")
    _, imported, *_ = queued(session, "imported", source=source)
    _, legacy, *_ = queued(session, "legacy", source=source)
    imported.planner_mode = "P0_IMPORT"
    imported.status = "COMPLETED"
    session.execute(express_priority.policies.insert().values(
        wave_id=legacy.id, source_id=source.id, pipeline_run_id=19, configuration_id=20,
        revision=1, priority=0, prefix="input/", bucket="bucket", destination="destination", route=""))
    session.commit()
    workers = [dict(wave_id=normal.id, priority_band="CRITICAL", effective_priority=0),
               dict(wave_id=legacy.id, priority_band="NORMAL")]
    payload = dict(waves=[dict(wave_id=imported.id)], continuous_lane=dict(
        workers=workers, next_decision=dict(wave_id=legacy.id), recent_dispatches=[dict(wave_id=imported.id)]))
    statements = []
    event.listen(session.get_bind(), "before_cursor_execute",
                 lambda conn, cursor, statement, *args: statements.append(statement.lower()))
    result = express_identity.queue(session, payload)
    assert len(statements) == 1 and "from objects" not in statements[0]
    assert "express_p0" not in str(payload)
    assert result["waves"][0]["express_p0"]
    lane = result["continuous_lane"]
    assert "express_p0" not in lane["workers"][0]
    assert lane["workers"][1]["express_p0"]
    assert lane["next_decision"]["express_p0"] and lane["recent_dispatches"][0]["express_p0"]
    assert main.list_wave_heads(source.id, session, page=1, limit=10)[0]["express_p0"]
