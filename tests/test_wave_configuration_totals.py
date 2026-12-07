"""Full configuration selections, independent of generated horizon/progress."""
import json

import pytest
from fastapi import HTTPException
from sqlalchemy import event, select, func
from sqlalchemy.exc import DBAPIError

from app import main as m, wave_configurations as configurations
from app import wave_configuration_totals as totals
from test_restored_transfer_priority import session
from test_wave_configurations import inventory, imported, dynamic, exhaust, edit_payload


def test_import_snapshot_includes_unmaterialized_files_and_survives_edits_and_completion(inventory):
    session, source, objects = inventory
    run, config = imported(session, source, objects[:6])
    assert session.scalar(select(m.ImportPipelineItem.id).where(
        m.ImportPipelineItem.pipeline_run_id == run.id, m.ImportPipelineItem.wave_id.is_(None)).limit(1))
    data = configurations.describe(session, config, source)["data_totals"]
    assert data == {"objects": 6, "size_bytes": 36, "scope": "selection"}
    assert totals.KEY not in configurations.describe(session, config, source)["initial_parameters"]
    configurations.edit(session, source.id, config.id, edit_payload(config))
    exhaust(session, run)
    objects[0].size_bytes = 9999
    session.commit()
    assert configurations.describe(session, config, source)["data_totals"] == data


def test_queued_import_and_legacy_membership_count_all_files_not_just_waves(inventory):
    session, source, objects = inventory
    imported(session, source, objects[:6])
    run, config = imported(session, source, objects[6:9])
    parameters = json.loads(config.parameters_json)
    parameters.pop(totals.KEY)
    config.parameters_json = json.dumps(parameters)
    session.commit()
    description = configurations.describe(session, config, source)
    assert description["wave_count"] == 0 and description["status"] == "QUEUED"
    assert description["data_totals"] == {"objects": 3, "size_bytes": 18, "scope": "selection"}
    assert totals.KEY not in json.loads(config.parameters_json), "GET must not write a backfill"


def test_normal_selection_includes_own_waves_and_all_still_eligible_objects(inventory):
    session, source, objects = inventory
    run, config = dynamic(session, source)
    m.materialize_dynamic_pipeline_horizon(session, m.runtime_settings(session), run)
    session.commit()
    initial = configurations.describe(session, config, source)
    assert initial["data_totals"]["objects"] is None, "Never present horizon size as configuration total"
    data = m.calculate_wave_configuration_totals(source.id, config.id, session)
    assert (data["objects"], data["size_bytes"], data["scope"]) == (12, 72, "selection")
    revision = config.revision
    exhaust(session, run)
    assert configurations.describe(session, config, source)["data_totals"] == {
        "objects": 12, "size_bytes": 72, "scope": "selection"}
    assert config.revision == revision


def test_normal_selection_respects_prefix_class_and_other_import_reservations(inventory):
    session, source, objects = inventory
    imported(session, source, [objects[1]])
    objects[10].storage_class = "STANDARD"
    session.commit()
    result = m.create_dynamic_waves(source.id, m.DynamicWaveCreate(max_bytes=10,
        restore_days=4, restore_tier="BULK", prefix="object-1", storage_class="DEEP_ARCHIVE"), session)
    run = session.get(m.DynamicPipelineRun, result["pipeline_run_id"])
    config = configurations.configuration_for_run(session, run)
    data = m.calculate_wave_configuration_totals(source.id, config.id, session)
    assert (data["objects"], data["size_bytes"]) == (1, 6), "Only object-11 is eligible"


def test_new_and_removed_imports_invalidate_only_open_normal_totals(inventory):
    session, source, objects = inventory
    _, normal = dynamic(session, source)
    assert m.calculate_wave_configuration_totals(source.id, normal.id, session)["objects"] == 12
    _, queued_import = imported(session, source, objects[:3])
    assert totals.KEY not in json.loads(normal.parameters_json)
    assert m.calculate_wave_configuration_totals(source.id, normal.id, session)["objects"] == 9
    configurations.remove(session, source.id, queued_import.id, queued_import.revision)
    session.commit()
    assert totals.KEY not in json.loads(normal.parameters_json)
    assert m.calculate_wave_configuration_totals(source.id, normal.id, session)["objects"] == 12
    assert normal.revision == 1


@pytest.mark.parametrize("mode", ["manual", "automatic", "prefix", "priority-import"])
def test_finite_modes_capture_totals_without_later_inventory_queries(inventory, mode):
    session, source, objects = inventory
    if mode == "manual":
        response = m.create_wave(source.id, m.WaveCreate(name="one", max_bytes=20,
            restore_days=4, restore_tier="BULK"), session)
    elif mode in {"automatic", "prefix"}:
        response = m.create_automatic_waves(source.id, m.AutomaticWaveCreate(max_bytes=20,
            restore_days=4, restore_tier="BULK", prefix="object-1" if mode == "prefix" else ""), session)
    else:
        response = m.create_prioritized_import_waves(source.id, m.PrioritizedWaveImport(
            content=f"s3://{source.s3_bucket}/{objects[0].object_key}", max_bytes=20,
            restore_days=4, restore_tier="BULK"), session)
    config = session.scalar(select(m.WaveCreationConfiguration))

    def no_inventory(_conn, _cursor, statement, _parameters, _context, _many):
        assert "objects" not in statement.lower() and "import_pipeline_items" not in statement.lower()

    event.listen(session.bind, "before_cursor_execute", no_inventory)
    try:
        data = totals.for_page(session, [config])[config.id]
    finally:
        event.remove(session.bind, "before_cursor_execute", no_inventory)
    assert data["objects"] == response["objects"]
    assert data["size_bytes"] == response["bytes"]
    parameters = json.loads(config.parameters_json)
    parameters.pop(totals.KEY)
    config.parameters_json = json.dumps(parameters)
    session.commit()
    assert totals.for_page(session, [config])[config.id] == data, "Legacy finite configurations use their own waves only"


def test_legacy_import_with_moved_membership_does_not_invent_zero_size(inventory):
    session, source, objects = inventory
    run, config = imported(session, source, objects[:5])
    parameters = json.loads(config.parameters_json)
    parameters.pop(totals.KEY)
    parameters["import_objects"] = 999
    config.parameters_json = json.dumps(parameters)
    session.commit()
    data = totals.for_page(session, [config])[config.id]
    assert data["objects"] == 999 and data["size_bytes"] is None
    with pytest.raises(HTTPException) as error:
        totals.calculate(session, source.id, config.id)
    assert error.value.status_code == 409
    assert totals.KEY not in json.loads(config.parameters_json)


def test_totals_cannot_be_calculated_through_another_source(inventory):
    session, source, objects = inventory
    _, config = imported(session, source, objects[:5])
    foreign = m.Source(name="foreign", s3_bucket="foreign", aws_region="us-east-1", destination_bucket="foreign")
    session.add(foreign)
    session.commit()
    with pytest.raises(HTTPException) as error:
        totals.calculate(session, foreign.id, config.id)
    assert error.value.status_code == 404


def test_count_timeout_rolls_back_the_snapshot_and_preserves_parameters(inventory, monkeypatch):
    session, source, _ = inventory
    _, config = dynamic(session, source)
    original = config.parameters_json
    execute = session.execute

    class Timeout(Exception):
        sqlstate = '57014'

    def timed_out(query, *args, **kwargs):
        sql = str(query)
        if 'coalesce(sum(objects.size_bytes)' in sql and 'FROM objects' in sql:
            raise DBAPIError(sql, {}, Timeout())
        return execute(query, *args, **kwargs)

    monkeypatch.setattr(session, 'execute', timed_out)
    with pytest.raises(HTTPException) as error:
        totals.calculate(session, source.id, config.id)
    assert error.value.status_code == 503
    assert config.parameters_json == original
    assert session.scalar(select(m.Source.id).where(m.Source.id == source.id)) == source.id


@pytest.mark.parametrize('session', ['postgres'], indirect=True)
def test_only_one_uncached_total_calculation_can_run_in_postgres(inventory):
    session, source, _ = inventory
    _, config = dynamic(session, source)
    with session.bind.begin() as other:
        other.execute(select(func.pg_advisory_xact_lock(0x5241494A494E544F)))
        with pytest.raises(HTTPException) as error:
            totals.calculate(session, source.id, config.id)
        assert error.value.status_code == 409
        assert totals.KEY not in json.loads(config.parameters_json)
        session.rollback()
    result = m.calculate_wave_configuration_totals(source.id, config.id, session)
    assert result['objects'] == 12 and result['size_bytes'] == 72
