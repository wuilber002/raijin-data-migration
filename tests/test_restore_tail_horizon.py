from test_wave_completion_preference import main as m, point, queued, session


def test_only_one_extra_plan_and_no_bootstrap_bypass(session):
    source, wave, _, _ = queued(session, "tail")
    active = [wave] + [queued(session, name, source=source)[1] for name in ("second", "third")]
    run = m.DynamicPipelineRun(source_id=source.id, planner_version="v8-lane-capacity")
    assert m.materialization_limit(session, run, active, 3) == 3
    point(session, wave)
    assert m.materialization_limit(session, run, active, 3) == 4
    assert m.materialization_limit(session, run, active[:2], 2) == 2
    assert m.materialization_limit(session, run, active + [wave], 3) == 3
    for status in ("RESTORING", "PAUSED", "RESTORE_SCHEDULED", "RESTORE_REQUEST_FAILED"):
        active[-1].status = status
        assert m.materialization_limit(session, run, active, 3) == 3
    active[-1].status = "TRANSFER_DRAINING"
    run.planner_version = m.express_import.PLANNER
    assert m.materialization_limit(session, run, active, 3) == 3
