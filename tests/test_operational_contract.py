import json
import os
from pathlib import Path
from types import SimpleNamespace

import pytest
from fastapi import HTTPException
from fastapi.responses import Response
from pydantic import ValidationError
from sqlalchemy import BigInteger, create_engine, event, func, select
from sqlalchemy.ext.compiler import compiles
from sqlalchemy.orm import sessionmaker


@compiles(BigInteger, "sqlite")
def _compile_big_integer_as_sqlite_integer(_type, _compiler, **_kwargs):
    """Keep PostgreSQL BIGINT models auto-incrementable in SQLite contract tests."""
    return "INTEGER"


_password = Path("/tmp/raijin-test-password-contract")
_password.write_text("test-password", encoding="utf-8")
os.environ.setdefault("DATABASE_URL", "sqlite+pysqlite:///:memory:")
os.environ.setdefault("POSTGRES_PASSWORD_FILE", str(_password))
os.environ.setdefault("OCI_RUNTIME_CONFIG_FILE", "/tmp/raijin-test-oci-runtime.json")

from datetime import datetime, timedelta, timezone

from app.main import AWS_CONNECTION_SCHEMA_VERSION, AwsConnection, Base, CostPricing, CostPricingUpdate, DeepAuditStart, DiscoveryChange, DiscoveryJob, DynamicPipelineRun, DynamicWaveCreate, Event, GlobalAwsPricing, LegacySourceConnectionMigration, MigrationProject, MultipartCheckpointPart, OCI_VAULT_SECRET_SEARCH_QUERY, ObjectRecord, ObjectState, ProjectClosureIssueRequest, ProjectClosureReport, RestoreAttempt, RestoreObjectResult, RuntimeSettings, RuntimeSettingsUpdate, Source, SourcePrefix, Task, TaskState, TransferDispatchBatch, TransferLaneMeasurement, TransferLaneSegment, TransferQueueItem, TransferQueueState, Wave, WaveCreate, WaveReprocessRequest, active_source_scope_conflicts, adaptive_restore_slot_limit, automatic_dynamic_duration_limit, capture_source_completion_estimate, connection_endpoint_configuration, continuous_lane_capacity_profile, continuous_lane_forecast_profile, create_dynamic_waves, deep_audits, delete_unexecuted_source_data, destination_provenance_matches, dynamic_schedule_times, dynamic_wave_plan, enqueue_available_transfer_objects, flight_board, freeze_source_endpoint_configuration, internal_rate_value, issue_project_closure_report, list_sources, mark_restore_reapproval_required, materialize_dynamic_pipeline_horizon, normalize_source_prefixes, observed_restore_forecast_seconds, observability, operations_overview, parse_aws_connection_payload, percentile_75, predict_object_transfer_seconds, project_closure_readiness, project_closure_snapshot, prometheus_metrics, public_rate_value, public_s3_rates_from_catalog, public_transfer_rates_from_catalog, refresh_dynamic_pipeline_run, refresh_transfer_queue_priorities, release_dynamic_restore_horizon, repair_completed_deep_audit_statuses, replan_dynamic_pipeline, reprocess_preview, reprocess_wave, restore_availability_poll_delay_seconds, restore_forecast_seconds, restore_queue_details, restore_result_diagnostics, safe_aws_error_summary, safe_aws_secret_validation_summary, safe_oci_error_summary, source_completion_report, source_completion_statistics, source_deep_audit_preview, source_key_in_scope, source_summary, source_throughput_samples, start_source_deep_audit, pause_deep_audit_queue, resume_deep_audit_queue, transfer_queue, wave_cost_estimate
from app.main import ConsolePresence, ConsolePresenceHeartbeat, console_presence_heartbeat
from app.main import object_requires_restore
from app.main import source_has_executed_wave
from app.main import destination_is_adoptable_external_copy, destination_requires_raijin_provenance, validate_destination
from app.main import IMPORT_PIPELINE_PLANNER_VERSION, ImportPipelineItem, PrioritizedWaveImport, parse_prioritized_wave_import, prioritized_wave_import_groups, prioritized_wave_import_preview
from app.main import app as raijin_app, healthz
from app.closure_report import build_artifacts, canonical_json, safe_csv_cell, sha256
from app.real_worker import CONTINUOUS_SETTLEMENT_GRACE_SECONDS, ContinuousBandwidthPlan, CriticalConcurrencyController, RAIKOU_AUDIT_TASK_KINDS, RAIKOU_RESTORE_TASK_KINDS, RAIKOU_TASK_KINDS, TRANSFER_TASK_KINDS, choose_cooperative_preemption_target, ensure_transfer_task, reconcile_completed_continuous_item_leases, reconcile_continuous_lane_history, restore_expiry_from_head_response, restored_from_head_response, restored_pending_archives_from_head, should_poll_restore_with_head, stalled_transfer_future_item_ids, task_kinds_for_role, validate_restore_preflight
from app import real_worker
from app import transfer_execution


def _align_test_source(source):
    """Give an operational fixture a real matching regional profile."""
    from app.main import AwsConnectionRegion
    connection = AwsConnection(label=f'connection-{source.name}', secret_ocid=f'secret-{source.name}',
        aws_account_id='123456789012', default_region='', control_bucket='')
    profile = AwsConnectionRegion(aws_connection=connection, aws_region=source.aws_region,
        control_bucket='control-bucket', active=True, s3_addressing_style='auto')
    source.aws_connection, source.aws_connection_region = connection, profile
    source.aws_bucket_region = source.aws_region
    from app.main import freeze_source_endpoint_configuration
    freeze_source_endpoint_configuration(source, connection)


def test_wave_failure_timestamp_matches_the_reported_task(monkeypatch):
    from app import main

    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    at = datetime(2026, 12, 21, 6, 11, 4, tzinfo=timezone.utc)
    kind = "SUBMIT_BATCH_RESTORE"
    task = dict(id=13330, kind=kind, attempts=1, state="FAILED", error="403 [request B]")
    report = dict(status="FAILED", tasks=[task])
    monkeypatch.setattr(main, "_read_wave_report", lambda *_: report)
    with sessionmaker(bind=engine)() as session:
        session.add(Task(**task, wave_id=55, created_at=at-timedelta(seconds=76)))
        def incident(wave, error, offset):
            session.add(Event(wave_id=wave, kind="TASK_FAILED_PERMANENTLY",
                message=f"{kind} requires operator action: {error}", created_at=at+timedelta(seconds=offset)))
        incident(55, task["error"], -100)
        incident(55, "403 [request A]", 5)
        incident(121, task["error"], 10)
        session.flush()
        stamp = main.wave_report(55, session)["failure_time"]
        assert stamp == dict(task_id=13330, created_at=at-timedelta(seconds=76))
        incident(55, task["error"], 0)
        session.flush()
        assert main.wave_report(55, session)["failure_time"]["failed_at"] == at
        task["error"] = "different snapshot"
        assert "failure_time" not in main.wave_report(55, session)


def test_object_model_contains_durable_multipart_checkpoint_fields():
    columns = ObjectRecord.__table__.columns
    assert {"multipart_upload_id", "multipart_part_size", "multipart_parts_json", "multipart_updated_at"} <= set(columns.keys())


def test_task_queue_explains_wait_and_only_offers_expired_running_leases_for_recovery():
    import app.main as main

    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    with sessionmaker(bind=engine)() as session:
        source = Source(name="queue-source", s3_bucket="queue-bucket", aws_region="us-east-1",
                        destination_bucket="queue-destination")
        session.add(source)
        session.flush()
        wave = Wave(source_id=source.id, name="queue-wave", max_bytes=1,
                    restore_days=7, restore_tier="BULK")
        session.add(wave)
        session.flush()
        now = datetime.now(timezone.utc)
        session.add_all([
            Task(wave_id=wave.id, kind="RESTORE", state=TaskState.RUNNING, attempts=1,
                 lease_expires_at=now - timedelta(minutes=2)),
            Task(wave_id=wave.id, kind="VERIFY", state=TaskState.RUNNING, attempts=1,
                 lease_expires_at=now + timedelta(minutes=2)),
            Task(wave_id=wave.id, kind="POLL", state=TaskState.READY, attempts=2,
                 available_at=now + timedelta(minutes=2)),
            Task(wave_id=wave.id, kind="DONE", state=TaskState.SUCCEEDED),
        ])
        session.commit()

        tasks = {row["kind"]: row for row in main.list_tasks(session=session)}
        assert tasks["RESTORE"]["recoverable"] is True
        assert "Lease expirado" in tasks["RESTORE"]["wait_reason"]
        assert tasks["VERIFY"]["recoverable"] is False
        assert "Em execução" in tasks["VERIFY"]["wait_reason"]
        assert "nova tentativa" in tasks["POLL"]["wait_reason"]
        assert tasks["DONE"]["recoverable"] is False
        assert tasks["RESTORE"]["source_name"] == source.name
        assert tasks["RESTORE"]["wave_name"] == wave.name

        expired_id = tasks["RESTORE"]["id"]
        active_id = tasks["VERIFY"]["id"]
        assert main.recover_expired_task(expired_id, session=session)["recovered"] is True
        assert main.recover_expired_task(expired_id, session=session)["recovered"] is False
        assert main.recover_expired_task(active_id, session=session)["recovered"] is False
        assert session.get(Task, expired_id).state == TaskState.READY
        assert session.get(Task, active_id).state == TaskState.RUNNING
        assert session.scalar(select(func.count(Event.id)).where(Event.kind == "TASK_RECOVERED")) == 1
        assert main.auth_route_requirement(f"/api/tasks/{expired_id}/recover", "POST") == main.ConsoleRole.OPERATOR
        assert main.auth_route_requirement(f"/api/tasks/{expired_id}/fail", "POST") == "INTERNAL"


def test_prioritized_wave_import_preserves_file_order_and_only_packs_discovered_objects():
    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    with sessionmaker(bind=engine)() as session:
        source = Source(name="priority-source", s3_bucket="priority-bucket", aws_region="us-east-1", destination_bucket="priority-destination")
        session.add(source)
        session.flush()
        session.add_all([
            ObjectRecord(source_id=source.id, object_key="first", size_bytes=6,
                         storage_class="GLACIER", state=ObjectState.DISCOVERED),
            ObjectRecord(source_id=source.id, object_key="second", size_bytes=6,
                         storage_class="DEEP_ARCHIVE", state=ObjectState.DISCOVERED),
            ObjectRecord(source_id=source.id, object_key="already-assigned", size_bytes=1, state=ObjectState.WAVE_ASSIGNED),
        ])
        session.commit()
        payload = PrioritizedWaveImport(
            content="\n".join([
                "s3://priority-bucket/second", "s3://priority-bucket/first",
                "s3://priority-bucket/missing", "s3://priority-bucket/already-assigned",
                "s3://priority-bucket/second",
            ]),
            max_bytes=10, restore_days=7, restore_tier="BULK",
        )
        plan = prioritized_wave_import_preview(session, source, payload)
        assert [item.object_key for item in plan["objects"]] == ["second", "first"]
        assert plan["missing"] == ["missing"]
        assert [item.object_key for item in plan["unavailable"]] == ["already-assigned"]
        assert plan["duplicates"] == 1
        assert [[item.object_key for item in group] for group, _oversized in plan["groups"]] == [["second"], ["first"]]
        assert plan["storage_classes"] == [
            {"storage_class": "DEEP_ARCHIVE", "objects": 1, "bytes": 6},
            {"storage_class": "GLACIER", "objects": 1, "bytes": 6},
        ]
        glacier_only = prioritized_wave_import_preview(session, source, PrioritizedWaveImport(
            content="s3://priority-bucket/second\ns3://priority-bucket/first",
            max_bytes=10, restore_days=7, restore_tier="BULK", storage_class="GLACIER",
        ))
        assert [item.object_key for item in glacier_only["objects"]] == ["first"]
        assert [item.object_key for item in glacier_only["filtered_out"]] == ["second"]


def test_prioritized_wave_import_rejects_uri_from_a_different_bucket():
    with pytest.raises(HTTPException, match="selected source uses"):
        parse_prioritized_wave_import("s3://another-bucket/key", "priority-bucket")


def test_import_pipeline_materializes_only_validated_list_items_and_leaves_other_discovery_rows():
    import app.main as main

    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine)
    with Session() as session:
        source = Source(name="import-pipeline", s3_bucket="priority-bucket", aws_region="us-east-1",
                        destination_bucket="priority-destination")
        settings = RuntimeSettings(id=1, dynamic_restore_horizon_waves=1)
        session.add_all([source, settings]); session.flush()
        chosen = [
            ObjectRecord(source_id=source.id, object_key=f"chosen-{index}", size_bytes=6,
                         state=ObjectState.DISCOVERED)
            for index in range(3)
        ]
        remaining = ObjectRecord(source_id=source.id, object_key="not-in-file", size_bytes=6,
                                 state=ObjectState.DISCOVERED)
        session.add_all([*chosen, remaining]); session.flush()
        run = DynamicPipelineRun(source_id=source.id, planner_version=main.IMPORT_PIPELINE_PLANNER_VERSION,
                                 status="SCHEDULED", scheduled_restores=True, target_max_bytes=10,
                                 target_transfer_seconds=3600, max_objects=100, restore_horizon_waves=1,
                                 restore_days=7, restore_tier="BULK")
        session.add(run); session.flush()
        session.add_all(ImportPipelineItem(pipeline_run_id=run.id, object_id=obj.id, sequence=index)
                        for index, obj in enumerate(chosen, start=1))
        session.flush()

        waves = materialize_dynamic_pipeline_horizon(session, settings, run)

        assert len(waves) == 2
        assert waves[0].planner_mode == "IMPORT_PIPELINE"
        assert chosen[0].wave_id == waves[0].id
        assert chosen[1].wave_id == waves[1].id
        assert chosen[2].wave_id is None
        assert remaining.wave_id is None
        assert remaining.state == ObjectState.DISCOVERED
        waves[0].status = "TRANSFER_DRAINING"
        assert materialize_dynamic_pipeline_horizon(session, settings, run) == []
        assert chosen[2].wave_id is None


@pytest.mark.parametrize('normalized', [False, True])
def test_failed_import_pipeline_recovery_preserves_history_and_replans_on_demand(normalized,monkeypatch):
    import app.main as main

    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    if normalized:
        from app import console_recovery_fragments
        with engine.begin() as connection:
            console_recovery_fragments.install(connection)
    with sessionmaker(bind=engine)() as session:
        source = Source(name="recover-import", s3_bucket="archive-bucket", aws_region="us-east-1",
                        destination_bucket="destination")
        settings = RuntimeSettings(id=1, dynamic_restore_horizon_waves=1)
        session.add_all([source, settings]); session.flush()
        run = DynamicPipelineRun(source_id=source.id, planner_version=IMPORT_PIPELINE_PLANNER_VERSION,
                                 status="NEEDS_ATTENTION", scheduled_restores=True,
                                 target_max_bytes=10, target_transfer_seconds=3600, max_objects=100,
                                 restore_horizon_waves=1, restore_days=4, restore_tier="BULK",
                                 next_sequence=3)
        session.add(run); session.flush()
        waves = [Wave(source_id=source.id, pipeline_run_id=run.id, name=f"import-{i}",
                      max_bytes=10, restore_days=4, restore_tier="BULK", status="PAUSED",
                      planner_mode="IMPORT_PIPELINE") for i in range(2)]
        session.add_all(waves); session.flush()
        objects = [ObjectRecord(source_id=source.id, wave_id=waves[i].id,
                                object_key=f"key-{i}", size_bytes=6,
                                storage_class="DEEP_ARCHIVE", state=ObjectState.WAVE_ASSIGNED)
                   for i in range(2)]
        session.add_all(objects); session.flush()
        session.add_all(ImportPipelineItem(pipeline_run_id=run.id, object_id=obj.id,
                                           sequence=i + 1, wave_id=waves[i].id)
                        for i, obj in enumerate(objects))
        session.add(Task(wave_id=waves[0].id, kind="SUBMIT_BATCH_RESTORE",
                         state=TaskState.FAILED, attempts=1,
                         error="RuntimeError: S3 Batch Operations job creation failed: ClientError (403 AccessDenied CreateJob)"))
        session.commit()

        preview = main.import_pipeline_recovery_preview(run.id, session)
        assert preview["recoverable"] is True
        assert preview["objects"] == 2
        with pytest.raises(HTTPException) as confirmation:
            main.recover_import_pipeline(run.id, main.PipelineRecoveryRequest(confirmed=False), session)
        assert confirmation.value.status_code == 422
        with monkeypatch.context() as patch:
            def no_public_report(*_,**__):pytest.fail('Recovery read the public cached/paged report')
            patch.setattr(main,'wave_report',no_public_report)
            result = main.recover_import_pipeline(run.id, main.PipelineRecoveryRequest(confirmed=True), session)
        successor_id = result["successor_run_id"]
        assert session.get(DynamicPipelineRun, run.id).status == "HISTORICAL"
        assert all(session.get(Wave, wave.id).status == "SUPERSEDED" for wave in waves)
        assert all(session.get(ObjectRecord, obj.id).state == ObjectState.DISCOVERED for obj in objects)
        assert all(session.get(ObjectRecord, obj.id).wave_id is None for obj in objects)
        assert main.wave_report(waves[0].id, session)["objects"] == 1
        assert main.wave_report(waves[0].id, session)["status"] == "SUPERSEDED"
        assert main.wave_objects(waves[0].id, session=session)["total"] == 1
        if normalized:
            for wave in waves:
                bundle = console_recovery_fragments.bundle(session.connection(), wave.id)
                snapshot = session.get(main.WaveRecoverySnapshot, wave.id)
                for field, document in bundle['fields'].items():
                    assert ''.join(console_recovery_fragments.part(session.connection(), document, part)[0]
                        for part in range(document['parts'])) == getattr(snapshot, field)
        # Historical waves have no attached objects after reassimilation. They
        # must never be mistaken for completed and audited transfers.
        for wave in waves:
            wave.status = "VERIFIED"  # simulate an older controller's repair
        session.flush()
        listed = {row["id"]: row for row in main.list_waves(source.id, session=session)}
        assert all(listed[wave.id]["status"] == "SUPERSEDED" for wave in waves)
        real_worker.reconcile_continuous_source_waves(session, source)
        assert all(wave.status == "SUPERSEDED" for wave in waves)
        assert session.scalar(select(Event.id).where(Event.kind == "TASK_FAILURE_RECOVERED")) is None
        assert session.scalar(select(func.count(Task.id)).where(Task.state == TaskState.READY)) == 0
        assert main.recover_import_pipeline(run.id, main.PipelineRecoveryRequest(confirmed=True), session)["successor_run_id"] == successor_id
        successor = session.get(DynamicPipelineRun, successor_id)
        assert successor.next_sequence == 3
        assert len(materialize_dynamic_pipeline_horizon(session, settings, successor)) == 2
        new_wave = session.scalar(select(Wave).where(Wave.pipeline_run_id == successor_id))
        assert new_wave is not None
        assert new_wave.name.endswith("wave-003")


def test_import_recovery_refuses_accepted_batch_job():
    import app.main as main

    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    with sessionmaker(bind=engine)() as session:
        source = Source(name="accepted-import", s3_bucket="archive-bucket", aws_region="us-east-1",
                        destination_bucket="destination")
        session.add(source); session.flush()
        run = DynamicPipelineRun(source_id=source.id, planner_version=IMPORT_PIPELINE_PLANNER_VERSION,
                                 status="NEEDS_ATTENTION", scheduled_restores=True)
        session.add(run); session.flush()
        wave = Wave(source_id=source.id, pipeline_run_id=run.id, name="accepted", max_bytes=10,
                    restore_days=4, restore_tier="BULK", status="PAUSED", batch_job_id="job-accepted")
        session.add(wave); session.flush()
        obj = ObjectRecord(source_id=source.id, wave_id=wave.id, object_key="key", size_bytes=6,
                           state=ObjectState.WAVE_ASSIGNED)
        session.add(obj); session.flush()
        session.add(ImportPipelineItem(pipeline_run_id=run.id, object_id=obj.id,
                                       sequence=1, wave_id=wave.id))
        session.commit()
        preview = main.import_pipeline_recovery_preview(run.id, session)
        assert preview["recoverable"] is False
        assert any("AWS Batch acceptance" in blocker for blocker in preview["blockers"])
        with pytest.raises(HTTPException) as conflict:
            main.recover_import_pipeline(run.id, main.PipelineRecoveryRequest(confirmed=True), session)
        assert conflict.value.status_code == 409


def test_failed_import_wave_validates_alone_until_explicit_pipeline_release():
    import app.main as main

    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    now = datetime(2026, 11, 30, 15, 0, tzinfo=timezone.utc)
    with sessionmaker(bind=engine)() as session:
        source = Source(name="isolated-import", s3_bucket="source", aws_region="us-east-1",
                        destination_bucket="destination")
        _align_test_source(source)
        settings = RuntimeSettings(id=1, dynamic_restore_max_slots=2)
        session.add_all([source, settings]); session.flush()
        run = DynamicPipelineRun(source_id=source.id, planner_version=IMPORT_PIPELINE_PLANNER_VERSION,
                                 status="NEEDS_ATTENTION", scheduled_restores=True,
                                 restore_horizon_waves=2, restore_days=4, restore_tier="BULK")
        session.add(run); session.flush()
        failed = Wave(source_id=source.id, pipeline_run_id=run.id, name="failed-first",
                      max_bytes=10, restore_days=4, restore_tier="BULK", status="FAILED",
                      planner_mode="IMPORT_PIPELINE", planned_restore_at=now,
                      planned_transfer_start_at=now + timedelta(hours=48),
                      predicted_restore_first_seconds=48 * 3600,
                      predicted_transfer_seconds=3600)
        waiting = Wave(source_id=source.id, pipeline_run_id=run.id, name="waiting-second",
                       max_bytes=10, restore_days=4, restore_tier="BULK", status="RESTORE_SCHEDULED",
                       planner_mode="IMPORT_PIPELINE", planned_restore_at=now,
                       planned_transfer_start_at=now + timedelta(hours=48),
                       predicted_restore_first_seconds=48 * 3600,
                       predicted_transfer_seconds=3600)
        session.add_all([failed, waiting]); session.flush()
        session.add_all([
            ObjectRecord(source_id=source.id, wave_id=wave.id, object_key=f"archive-{index}",
                         size_bytes=10, state=ObjectState.WAVE_ASSIGNED)
            for index, wave in enumerate([failed, waiting])
        ])
        session.add(Task(wave_id=failed.id, kind="SUBMIT_BATCH_RESTORE", state=TaskState.FAILED,
                         attempts=1, error="Restore preflight failed"))
        session.commit()

        failed.batch_job_id = "ambiguous-prior-job"
        assert reprocess_preview(failed.id, session)["single_wave_validation_available"] is False
        failed.batch_job_id = None
        session.commit()
        preview = reprocess_preview(failed.id, session)
        assert preview["single_wave_validation_required"] is True
        assert preview["single_wave_validation_available"] is True
        assert preview["affected_objects"] == 1
        with pytest.raises(HTTPException) as unguarded:
            reprocess_wave(failed.id, WaveReprocessRequest(), session)
        assert unguarded.value.status_code == 409
        result = reprocess_wave(failed.id, WaveReprocessRequest(validate_single_wave=True), session)
        assert result["validation_wave_id"] == failed.id
        assert run.restore_validation_wave_id == failed.id
        assert failed.status == "RESTORE_SCHEDULED"

        stale_sibling_task = Task(wave_id=waiting.id, kind="SUBMIT_BATCH_RESTORE",
                                  state=TaskState.READY)
        session.add(stale_sibling_task); session.commit()
        real_worker.submit_restore(session, stale_sibling_task, settings)
        assert stale_sibling_task.state == TaskState.CANCELLED
        assert waiting.status == "RESTORE_SCHEDULED"

        assert release_dynamic_restore_horizon(session, settings, now=now.replace(tzinfo=None)) == 1
        first_task = session.scalar(select(Task).where(
            Task.wave_id == failed.id, Task.kind == "SUBMIT_BATCH_RESTORE",
            Task.state == TaskState.READY,
        ))
        assert first_task is not None
        with pytest.raises(HTTPException) as premature:
            main.release_pipeline_restore_validation(
                run.id, main.PipelineRestoreValidationReleaseRequest(confirmed=True), session)
        assert premature.value.status_code == 409

        first_task.state = TaskState.SUCCEEDED
        failed.batch_job_id = "accepted-job"
        failed.status = "RESTORE_REQUESTED"
        session.commit()
        assert release_dynamic_restore_horizon(session, settings, now=now.replace(tzinfo=None)) == 0
        assert session.scalar(select(Task.id).where(
            Task.wave_id == waiting.id, Task.kind == "SUBMIT_BATCH_RESTORE",
            Task.state == TaskState.READY,
        )) is None
        with pytest.raises(HTTPException) as job_id_not_enough:
            main.release_pipeline_restore_validation(
                run.id, main.PipelineRestoreValidationReleaseRequest(confirmed=True), session)
        assert job_id_not_enough.value.status_code == 409
        failed.status = "RESTORE_REQUEST_ACCEPTED"
        session.commit()
        with pytest.raises(HTTPException) as unconfirmed:
            main.release_pipeline_restore_validation(
                run.id, main.PipelineRestoreValidationReleaseRequest(), session)
        assert unconfirmed.value.status_code == 422
        main.release_pipeline_restore_validation(
            run.id, main.PipelineRestoreValidationReleaseRequest(confirmed=True), session)
        assert run.restore_validation_wave_id is None
        assert release_dynamic_restore_horizon(session, settings, now=now.replace(tzinfo=None)) == 1
        assert session.scalar(select(Task.id).where(
            Task.wave_id == waiting.id, Task.kind == "SUBMIT_BATCH_RESTORE",
            Task.state == TaskState.READY,
        )) is not None


def test_paused_import_pipeline_never_materializes_extra_waves_or_bypasses_scheduler():
    import app.main as main

    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    with sessionmaker(bind=engine)() as session:
        source = Source(name="paused-import", s3_bucket="archive-bucket", aws_region="us-east-1",
                        destination_bucket="destination")
        settings = RuntimeSettings(id=1, dynamic_restore_horizon_waves=2)
        session.add_all([source, settings]); session.flush()
        run = DynamicPipelineRun(source_id=source.id, planner_version=IMPORT_PIPELINE_PLANNER_VERSION,
                                 status="SCHEDULED", scheduled_restores=True,
                                 target_max_bytes=10, target_transfer_seconds=3600, max_objects=100,
                                 restore_horizon_waves=2, restore_days=4, restore_tier="BULK")
        session.add(run); session.flush()
        wave = Wave(source_id=source.id, pipeline_run_id=run.id, name="paused", max_bytes=10,
                    restore_days=4, restore_tier="BULK", status="PAUSED")
        session.add(wave); session.flush()
        obj = ObjectRecord(source_id=source.id, object_key="unassigned", size_bytes=6,
                           state=ObjectState.DISCOVERED)
        session.add(obj); session.flush()
        session.add(ImportPipelineItem(pipeline_run_id=run.id, object_id=obj.id, sequence=1))
        assert materialize_dynamic_pipeline_horizon(session, settings, run) == []
        assert run.status == "NEEDS_ATTENTION"
        with pytest.raises(HTTPException) as conflict:
            main.resume_wave(wave.id, session)
        assert conflict.value.status_code == 409
        assert obj.wave_id is None


def test_import_pipeline_rejects_missing_items_without_csv_and_exclusion_consent():
    import app.main as main

    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine)
    with Session() as session:
        connection = AwsConnection(label='strict-import-connection', secret_ocid='strict-secret',
            aws_account_id='123456789012', default_region='', control_bucket='')
        profile = main.AwsConnectionRegion(aws_connection=connection, aws_region='us-east-1',
            control_bucket='strict-control', active=True, s3_addressing_style='auto')
        source = Source(name="strict-import", s3_bucket="strict-bucket", aws_region="us-east-1",
                        aws_bucket_region='us-east-1', aws_connection=connection, aws_connection_region=profile,
                        destination_bucket="destination")
        main.freeze_source_endpoint_configuration(source, connection)
        session.add(source); session.flush()
        discovered = ObjectRecord(source_id=source.id, object_key="present", size_bytes=1,
                                  state=ObjectState.DISCOVERED)
        session.add(discovered); session.commit()
        payload = PrioritizedWaveImport(
            content="s3://strict-bucket/present\ns3://strict-bucket/absent",
            max_bytes=10, restore_days=7, restore_tier="BULK",
        )

        with pytest.raises(HTTPException, match="Baixe o CSV e confirme explicitamente") as rejected:
            main.create_import_continuous_pipeline(source.id, payload, session)
        assert rejected.value.status_code == 409

        assert session.scalar(select(func.count(DynamicPipelineRun.id))) == 0
        assert discovered.state == ObjectState.DISCOVERED
        assert discovered.wave_id is None


def test_runtime_health_probe_is_available_without_authentication_or_database_access():
    route = next(route for route in raijin_app.routes if route.path == "/healthz")
    assert route.endpoint is healthz
    assert healthz() == {
        "status": "ok",
        "service": "raijin-data-migration",
        "revision": os.environ.get("RAIJIN_BUILD_REVISION", "development"),
    }


def test_operational_alert_ticker_has_a_dedicated_lightweight_endpoint():
    route = next(route for route in raijin_app.routes if route.path == "/api/operational-alerts")
    assert route.methods == {"GET"}


def test_anonymous_console_presence_counts_sessions_and_expires_stale_heartbeats():
    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    with sessionmaker(bind=engine)() as session:
        stale_session_id = "00000000-0000-4000-8000-000000000000"
        stale = ConsolePresence(
            session_id=stale_session_id,
            first_seen_at=datetime.now(timezone.utc) - timedelta(minutes=5),
            last_seen_at=datetime.now(timezone.utc) - timedelta(minutes=3),
        )
        session.add(stale)
        session.commit()
        heartbeat = ConsolePresenceHeartbeat(session_id="11111111-1111-4111-8111-111111111111")
        first = console_presence_heartbeat(heartbeat, session)
        second = console_presence_heartbeat(heartbeat, session)
        assert first == {"active_consoles": 1, "window_seconds": 120}
        assert second == first
        assert session.get(ConsolePresence, stale_session_id) is None
        row = session.get(ConsolePresence, heartbeat.session_id)
        assert row is not None
        assert {"session_id", "first_seen_at", "last_seen_at"} <= set(ConsolePresence.__table__.columns.keys())


def test_anonymous_presence_contract_never_uses_personal_identifiers():
    page = Path("app/static/index.html").read_text(encoding="utf-8")
    source = Path("app/main.py").read_text(encoding="utf-8")
    assert "/api/console-presence/heartbeat" in page
    assert "anonymous-console-session" in page
    assert "Consoles ativas" in page
    assert "Presença anônima na console" in page
    assert "heartbeat: últimos 2 min" in page
    assert "CONSOLE_PRESENCE_WINDOW_SECONDS = 120" in source
    assert "client_ip" not in source[source.index("class ConsolePresence"):source.index("class Event")]


def _completed_closure_project(session):
    now = datetime(2026, 9, 25, 12, tzinfo=timezone.utc)
    project = MigrationProject(name="Customer closure")
    session.add(project); session.flush()
    source = Source(name="closure-source", s3_bucket="customer-source", aws_region="us-east-1",
                    destination_bucket="customer-destination", destination_prefix="closure-source",
                    migration_project_id=project.id, status="DISCOVERED",
                    discovery_completed_at=now - timedelta(hours=2),
                    destination_validation_status="VALID", destination_validation_at=now)
    session.add(source); session.flush()
    wave = Wave(source_id=source.id, name="closure-wave-001", max_bytes=10,
                restore_days=3, restore_tier="BULK", status="COMPLETED")
    session.add(wave); session.flush()
    session.add(ObjectRecord(source_id=source.id, wave_id=wave.id, object_key="=invoice.csv",
        destination_object_key="closure-source/=invoice.csv", size_bytes=10,
        storage_class="DEEP_ARCHIVE", state=ObjectState.TRANSFERRED,
        restore_requested_at=now - timedelta(days=2), restored_at=now - timedelta(hours=3),
        transfer_started_at=now - timedelta(hours=2), transferred_at=now - timedelta(hours=1),
        delivery_integrity_status="OCI_ACCEPTED", delivery_integrity_algorithm="SHA-256",
        delivery_integrity_checksum="abc", delivery_integrity_verified_at=now - timedelta(hours=1)))
    session.commit()
    return project, source, wave, now


def test_project_closure_reuses_current_source_counts_without_repeating_inventory_aggregate():
    from app import main
    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    with sessionmaker(bind=engine)() as session:
        project, source, wave, _ = _completed_closure_project(session)
        for identity, state, current in [(1, ObjectState.VERIFIED, True),
                                         (2, ObjectState.FAILED, True),
                                         (3, ObjectState.FAILED, False)]:
            session.add(ObjectRecord(source_id=source.id, wave_id=wave.id, object_key=f'item-{identity}',
                size_bytes=20, storage_class='STANDARD', state=state, is_current_revision=current))
        session.commit()
        expected = main.migration_project_metrics(session, project)
        queries = []
        event.listen(session.connection(), 'before_cursor_execute',
                     lambda _c, _cursor, sql, *_args: queries.append(' '.join(sql.lower().split())))
        actual = project_closure_readiness(session, project)
        assert actual['project'] == expected
        assert actual['project']['inventory']['objects'] == 3
        assert actual['source_aggregates'][source.id]['failed'] == 1
        assert not actual['ready']
        assert sum('group by objects.source_id' in sql for sql in queries) == 1


def test_project_closure_gates_require_current_destination_evidence_and_no_pending_work():
    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    with sessionmaker(bind=engine)() as session:
        project, source, wave, now = _completed_closure_project(session)
        ready = project_closure_readiness(session, project)
        assert ready["ready"] is True
        assert ready["warnings"] == []
        assert "cost" not in ready["project"]

        source.destination_validation_at = now - timedelta(hours=4)
        session.add(Task(wave_id=wave.id, kind="TRANSFER_CONTINUOUS", state=TaskState.READY))
        wave.status = "TRANSFER_DRAINING"
        session.commit()
        blocked = project_closure_readiness(session, project)
        assert blocked["ready"] is False
        codes = {item["code"] for item in blocked["blockers"]}
        assert {"DESTINATION_VALIDATION_STALE", "PENDING_TASKS", "PENDING_WAVES"} <= codes


def test_project_closure_issue_is_immutable_versioned_and_requires_revision_reason():
    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    with sessionmaker(bind=engine, expire_on_commit=False)() as session:
        project, _, _, _ = _completed_closure_project(session)
        first = issue_project_closure_report(project.id, ProjectClosureIssueRequest(
            generated_by="contract-test"), session)
        report = session.get(ProjectClosureReport, first["id"])
        assert report.revision == 1 and report.pdf_bytes.startswith(b"%PDF-1.4")
        assert sha256(report.pdf_bytes) == report.pdf_sha256
        assert sha256(report.package_bytes) == report.package_sha256
        assert not any(token in report.snapshot_json.lower() for token in (
            "password", "secret_ocid", "access_key", "private_endpoint"
        ))
        frozen_snapshot = report.snapshot_json
        with pytest.raises(HTTPException) as error:
            issue_project_closure_report(project.id, ProjectClosureIssueRequest(
                generated_by="contract-test"), session)
        assert error.value.status_code == 422
        second = issue_project_closure_report(project.id, ProjectClosureIssueRequest(
            generated_by="contract-test", reason="Cliente solicitou nova emissão"), session)
        assert second["revision"] == 2 and second["supersedes_report_id"] == report.id
        assert session.get(ProjectClosureReport, report.id).snapshot_json == frozen_snapshot


def test_project_closure_uses_union_of_overlapping_shared_lane_intervals():
    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    with sessionmaker(bind=engine)() as session:
        project, first_source, first_wave, now = _completed_closure_project(session)
        second_source = Source(name="closure-source-2", s3_bucket="customer-source-2",
            aws_region="us-east-1", destination_bucket="customer-destination",
            destination_prefix="closure-source-2", migration_project_id=project.id,
            status="DISCOVERED", discovery_completed_at=now - timedelta(hours=2),
            destination_validation_status="VALID", destination_validation_at=now)
        session.add(second_source); session.flush()
        second_wave = Wave(source_id=second_source.id, name="closure-wave-002", max_bytes=10,
            restore_days=3, restore_tier="BULK", status="COMPLETED")
        session.add(second_wave); session.flush()
        second_object = ObjectRecord(source_id=second_source.id, wave_id=second_wave.id,
            object_key="other", destination_object_key="closure-source-2/other", size_bytes=10,
            storage_class="DEEP_ARCHIVE", state=ObjectState.TRANSFERRED,
            restore_requested_at=now-timedelta(days=2), restored_at=now-timedelta(hours=3),
            transfer_started_at=now-timedelta(hours=2), transferred_at=now-timedelta(hours=1),
            delivery_integrity_status="OCI_ACCEPTED", delivery_integrity_algorithm="SHA-256",
            delivery_integrity_checksum="def", delivery_integrity_verified_at=now-timedelta(hours=1))
        session.add(second_object); session.flush()
        first_object = session.scalar(select(ObjectRecord).where(ObjectRecord.source_id == first_source.id))
        for source, wave, obj in ((first_source, first_wave, first_object),
                                  (second_source, second_wave, second_object)):
            item = TransferQueueItem(project_id=project.id, source_id=source.id, wave_id=wave.id,
                object_id=obj.id, size_bytes=10, state=TransferQueueState.TRANSFERRED)
            session.add(item); session.flush()
            session.add(TransferLaneSegment(source_id=source.id, wave_id=wave.id,
                queue_item_id=item.id, started_at=now-timedelta(hours=2),
                completed_at=now-timedelta(hours=1), bytes_transferred=10))
        session.commit()
        readiness = project_closure_readiness(session, project)
        snapshot = project_closure_snapshot(session, project, readiness,
            report_id="RJN-OVERLAP", revision=1, generated_at=now)
        assert snapshot["execution"]["transfer_actual_seconds"] == 3600


def test_closure_artifact_contains_manifest_hashes_and_safe_csv_cells():
    snapshot = {"report_id": "RJN-1", "revision": 1, "generated_at": "2026-09-25T12:00:00Z",
        "application": {"version": "1", "revision": "abc", "mode": "REAL"},
        "project": {"id": 1, "name": "Customer", "created_at": "2026-09-01T00:00:00Z"},
        "closure": {"status": "COMPLETED", "reservations": []},
        "totals": {"sources": 1, "waves": 1, "objects": 1, "bytes": 10,
            "delivered_objects": 1, "delivered_bytes": 10, "object_percent": 100.0,
            "byte_percent": 100.0, "destination_differences": 0},
        "sources": [{"id": 1, "name": "S", "deactivated": False, "s3_bucket": "b",
            "aws_region": "r", "destination_bucket": "d", "destination_prefix": "p",
            "objects": 1, "bytes": 10, "delivered_objects": 1, "delivered_bytes": 10,
            "delivery_accepted_objects": 1,
            "destination_validation_status": "VALID", "destination_validated_at": "2026-09-25T11:00:00Z",
            "destination_differences": {"missing": 0, "size_mismatches": 0, "metadata_mismatches": 0, "extras": 0}}],
        "waves": [{"id": 1, "source_name": "S", "name": "W", "status": "COMPLETED",
            "restore_tier": "BULK", "restore_days": 3, "objects": 1, "bytes": 10,
            "restore_requested_at": None, "first_available_at": None, "restore_completed_at": None,
            "transfer_started_at": None, "transfer_completed_at": None}],
        "inventory": [{"source_name": "S", "object_key": "=cmd", "destination_object_key": "p/=cmd",
            "version_id": None, "size_bytes": 10, "storage_class": "GLACIER", "state": "TRANSFERRED",
            "wave_id": 1, "transferred_at": None, "delivery_integrity_status": "OCI_ACCEPTED",
            "checksum_algorithm": "SHA-256", "delivery_checksum": "x"}],
        "execution": {"restore_estimated_seconds": 1, "restore_actual_seconds": 1,
            "transfer_estimated_seconds": 1, "transfer_actual_seconds": 1,
            "average_throughput_mbps": 1.0, "maximum_throughput_mbps": 1.0,
            "items_with_retry": 0, "lease_recovery_events": 0}}
    artifacts = build_artifacts(snapshot)
    assert artifacts["manifest_sha256"].encode() in artifacts["pdf"]
    import zipfile
    import io
    with zipfile.ZipFile(io.BytesIO(artifacts["package"])) as archive:
        expected = {"relatorio-final.pdf", "manifest.json", "project-summary.json", "sources.csv",
                    "waves.csv", "inventory.csv", "destination-validation.csv", "exceptions.csv",
                    "checksums.sha256"}
        assert expected == set(archive.namelist())
        manifest = json.loads(archive.read("manifest.json"))
        for name, evidence in manifest["files"].items():
            assert sha256(archive.read(name)) == evidence["sha256"]
        assert b"'=cmd" in archive.read("inventory.csv")
        package_text = b"\n".join(archive.read(name).lower() for name in archive.namelist()
                                   if name.endswith((".json", ".csv")))
        assert b"cost" not in package_text and b"deep_audit" not in package_text
        assert b"separado" not in package_text
    assert safe_csv_cell("+formula") == "'+formula"
    assert canonical_json({"b": 1, "a": 2}) == b'{"a":2,"b":1}'


def test_project_closure_schema_serializes_concurrent_revision_identity():
    constraints = [
        {column.name for column in constraint.columns}
        for constraint in ProjectClosureReport.__table__.constraints
        if isinstance(constraint, __import__("sqlalchemy").UniqueConstraint)
    ]
    assert {"project_id", "revision"} in constraints
    assert {"report_id"} in constraints


def test_migration_project_name_can_be_corrected_without_changing_its_identity():
    import app.main as main

    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    with sessionmaker(bind=engine)() as session:
        project = MigrationProject(name="Internal preproduction name")
        session.add(project); session.commit()
        project_id = project.id

        result = main.update_migration_project(project_id,
            main.MigrationProjectUpdate(name="Customer migration"), session)

        assert result["id"] == project_id
        assert result["name"] == "Customer migration"


def test_platform_status_exposes_the_real_runtime_domain(tmp_path, monkeypatch):
    import json
    import app.main as main

    generated_at = datetime(2026, 9, 8, 0, 1, tzinfo=timezone.utc)
    snapshot = tmp_path / "status.json"
    snapshot.write_text(json.dumps({
        "available": True,
        "generated_at": "2026-09-08T00:00:00Z",
        "services": {
            "migration_systemd": "inactive",
            "postgres_container": "running",
            "app_container": "running",
            "raikou_shin_worker": "running",
            "raikou_sei_worker": "running",
            "raikou_ko_worker": "running",
            "raikou_kai_worker": "running",
            "transfer_worker": "running",
            "postgres_backup_timer": "active",
            "platform_status_timer": "active",
        },
        "last_postgres_backups": {
            "REAL": {"path": "/backups/migration-20260908.dump"},
        },
    }), encoding="utf-8")
    monkeypatch.setattr(main, "platform_status_file", str(snapshot))
    monkeypatch.setattr(main, "utcnow", lambda: generated_at)
    result = main.platform_status()

    assert result["last_postgres_backup"]["path"] == "/backups/migration-20260908.dump"
    assert "migration_systemd" not in result["services"]
    assert result["stale"] is False
    assert result["age_seconds"] == 60


def test_platform_status_rejects_a_stale_snapshot_without_exposing_old_metrics(tmp_path, monkeypatch):
    import json
    import app.main as main

    snapshot = tmp_path / "status.json"
    snapshot.write_text(json.dumps({
        "available": True,
        "generated_at": "2026-09-08T00:00:00Z",
        "resources": {"cpu_percent": 0, "memory_percent": 10},
        "services": {"app_container": "running"},
        "last_postgres_backups": {"REAL": {"path": "/old.dump"}},
    }), encoding="utf-8")
    monkeypatch.setattr(main, "platform_status_file", str(snapshot))
    monkeypatch.setattr(main, "utcnow", lambda: datetime(2026, 9, 8, 0, 4, 1, tzinfo=timezone.utc))

    result = main.platform_status()

    assert result["available"] is False
    assert result["stale"] is True
    assert result["age_seconds"] == 241
    assert result["resources"] == {}
    assert result["services"] == {}
    assert result["last_postgres_backup"] is None


@pytest.mark.parametrize("create_invalid", [False, True])
def test_platform_status_reports_missing_or_invalid_snapshot_as_unavailable(
    tmp_path, monkeypatch, create_invalid
):
    import app.main as main

    snapshot = tmp_path / "status.json"
    if create_invalid:
        snapshot.write_text("{not-json", encoding="utf-8")
    monkeypatch.setattr(main, "platform_status_file", str(snapshot))

    result = main.platform_status()

    assert result["available"] is False
    assert result["stale"] is False
    assert result["resources"] == {}
    assert result["services"] == {}


def test_platform_status_collector_tracks_the_real_raijin_runtime():
    script = Path("scripts/write-platform-status.sh").read_text(encoding="utf-8")
    assert "latest_backup_json 'migration-*.dump'" in script
    assert '"last_postgres_backups"' in script
    assert '"cpu_count"' in script
    bootstrap = Path("scripts/bootstrap.sh").read_text(encoding="utf-8")
    assert "OnActiveSec=30" in bootstrap
    assert "systemctl restart raijin-platform-status.timer" in bootstrap


def test_postgres_update_backups_are_atomic_and_bounded():
    backup_script = Path("scripts/backup-postgres.sh").read_text(encoding="utf-8")
    update_script = Path("scripts/process-update-request.sh").read_text(encoding="utf-8")

    assert "update_retention_count=7" in backup_script
    assert "migration-update-*.dump" in backup_script
    assert "mktemp \"$backup_root/.migration-$reason-$timestamp.XXXXXX.tmp\"" in backup_script
    assert 'mv "$temporary_file" "$backup_file"' in backup_script
    assert '"$backup" --reason update' in update_script


def test_source_model_has_a_durable_discovery_page_checkpoint():
    columns = Source.__table__.columns
    assert {"discovery_continuation_token", "discovery_prefix_index", "discovery_pages_completed", "discovery_objects_inserted", "discovery_started_at", "discovery_elapsed_seconds"} <= set(columns.keys())
    assert {"source_id", "prefix"} <= set(SourcePrefix.__table__.columns.keys())
    worker = Path("app/real_worker.py").read_text(encoding="utf-8")
    assert 'request["ContinuationToken"] = continuation_token' in worker
    assert "DISCOVERY_CHECKPOINT_PAGES = 1" in worker
    assert "prefixes = source_prefix_values(source)" in worker
    assert "session.bulk_insert_mappings(ObjectRecord, pending_rows)" in worker
    assert "Atomically persist a bounded discovery batch" in worker


def test_real_source_freezes_generic_private_endpoint_profile_before_execution():
    import app.main as module
    connection = AwsConnection(
        id=1,
        label="private-endpoints", secret_ocid="ocid1.vaultsecret.oc1..local", aws_account_id="123456789012",
        default_region="us-east-1", control_bucket="control",
        sts_endpoint_url="https://sts.us-east-1.separado.internal",
        s3_endpoint_url="https://vpce-separado-local.s3.us-east-1.separado.internal",
        s3control_endpoint_url="https://control.vpce-separado-local.s3.us-east-1.separado.internal",
        s3_addressing_style="virtual", tls_ca_bundle_path="/etc/separado-local-ca/separado-local.crt",
    )
    profile = module.AwsConnectionRegion(id=1, aws_connection_id=1, aws_region='us-east-1', active=True,
        control_bucket='control', **connection_endpoint_configuration(connection))
    source = Source(name="frozen-endpoint", s3_bucket="source", aws_region="us-east-1",
        aws_bucket_region='us-east-1', aws_connection_id=1, destination_bucket="destination")
    source.aws_connection = connection
    source.aws_connection_region = profile
    freeze_source_endpoint_configuration(source, connection)
    frozen = source.aws_endpoint_snapshot_json
    connection.s3_endpoint_url = "https://changed.example.invalid"
    assert "changed.example.invalid" not in frozen
    assert connection_endpoint_configuration(connection)["s3_endpoint_url"] == "https://changed.example.invalid"
    assert '"s3_addressing_style": "virtual"' in frozen
    assert module.source_s3_transfer_endpoint_mode(source) == "PRIVATE"
    source.aws_endpoint_snapshot_json = "{}"
    assert module.source_s3_transfer_endpoint_mode(source) == "UNCONFIGURED"
    profile.s3_endpoint_url = None
    freeze_source_endpoint_configuration(source, connection)
    assert module.source_s3_transfer_endpoint_mode(source) == "PUBLIC"


def test_source_list_exposes_frozen_s3_transfer_endpoint_mode():
    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine)
    with Session() as session:
        connection = AwsConnection(
            label="private-transfer", secret_ocid="ocid1.vaultsecret.oc1..private",
            aws_account_id="123456789012", default_region="us-east-1", control_bucket="control",
            s3_endpoint_url="https://bucket.vpce-example.s3.us-east-1.vpce.amazonaws.com",
        )
        source = Source(name="private-transfer-source", s3_bucket="source", aws_region="us-east-1",
                        aws_bucket_region='us-east-1', destination_bucket="destination", aws_connection=connection)
        import app.main as module
        source.aws_connection_region = module.AwsConnectionRegion(aws_connection=connection,
            aws_region='us-east-1', control_bucket='control', active=True,
            **connection_endpoint_configuration(connection))
        session.add(source)
        session.flush()
        freeze_source_endpoint_configuration(source, connection)
        session.commit()
        assert list_sources(session=session)[0]["s3_transfer_endpoint_mode"] == "PRIVATE"


def test_bulk_restore_fallback_is_48_hours():
    assert restore_forecast_seconds("BULK") == (48 * 3600, 48 * 3600)
    assert restore_forecast_seconds("STANDARD") == (12 * 3600, 12 * 3600)


def test_observability_excludes_recovered_failures_and_restore_poll_cycles():
    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine)
    now = datetime.now(timezone.utc)
    with Session() as session:
        source = Source(id=901, name="observability", s3_bucket="source", aws_region="us-east-1",
                        destination_bucket="destination")
        recovered = Wave(id=902, source_id=source.id, name="recovered", max_bytes=1,
                         restore_days=1, restore_tier="BULK", status="COMPLETED")
        polling = Wave(id=903, source_id=source.id, name="polling", max_bytes=1,
                       restore_days=1, restore_tier="BULK", status="RESTORING")
        retrying = Wave(id=904, source_id=source.id, name="retrying", max_bytes=1,
                        restore_days=1, restore_tier="BULK", status="RESTORED")
        lease_recovered = Wave(id=909, source_id=source.id, name="lease-recovered", max_bytes=1,
                               restore_days=1, restore_tier="BULK", status="RESTORED")
        session.add_all([source, recovered, polling, retrying, lease_recovered]); session.flush()
        session.add_all([
            Task(id=905, wave_id=recovered.id, kind="SUBMIT_BATCH_RESTORE", state=TaskState.FAILED,
                 attempts=1, error="historic TLS failure", available_at=now),
            Task(id=906, wave_id=recovered.id, kind="SUBMIT_BATCH_RESTORE", state=TaskState.SUCCEEDED,
                 attempts=1, available_at=now),
            Task(id=907, wave_id=polling.id, kind="POLL_RESTORE", state=TaskState.READY,
                 attempts=25, error="objects still unavailable", available_at=now),
            Task(id=908, wave_id=retrying.id, kind="TRANSFER_CONTINUOUS", state=TaskState.READY,
                 attempts=2, failure_count=1, error="temporary provider failure", available_at=now),
            Task(id=910, wave_id=lease_recovered.id, kind="TRANSFER_CONTINUOUS", state=TaskState.READY,
                 attempts=4, failure_count=0, error="Lease expired", available_at=now),
        ])
        session.commit()

        result = observability(session)

    assert result["tasks"]["failed"] == 0
    assert result["tasks"]["retrying"] == 1


def test_observability_exposes_overdue_unsubmitted_restore_deadlines():
    import app.main as main
    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine)
    now = datetime.now(timezone.utc)
    with Session() as session:
        source = Source(name="deadline-observability", s3_bucket="source",
                        aws_region="us-east-1", destination_bucket="destination")
        missed = Wave(source=source, name="missed", max_bytes=1, restore_days=7,
                      restore_tier="BULK", status="RESTORE_SCHEDULED",
                      restore_submission_deadline_at=now - timedelta(minutes=7))
        submitted = Wave(source=source, name="submitted", max_bytes=1, restore_days=7,
                         restore_tier="BULK", status="RESTORE_SCHEDULED",
                         restore_submission_deadline_at=now - timedelta(minutes=7))
        session.add_all([source, missed, submitted]); session.flush()
        session.add(Task(wave_id=submitted.id, kind="SUBMIT_BATCH_RESTORE",
                         state=TaskState.READY))
        session.commit()

        summary = main.observability(session)
        details = main.observability_details("restore_deadlines", session=session)

    assert summary["planning"]["restore_submission_deadline_missed"] == 1
    assert summary["planning"]["waves"][0]["wave_name"] == "missed"
    assert details["rows"][0]["wave"] == "missed"
    assert details["rows"][0]["state"] == "ACTION_REQUIRED"


def test_global_lane_forecast_serializes_expiry_work_across_sources():
    """Expiry ETA must use one physical lane, never one lane per source."""
    import app.main as main
    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine)
    now = datetime.now(timezone.utc)
    with Session() as session:
        first_source = Source(name="forecast-one", s3_bucket="one", aws_region="us-east-1",
                              destination_bucket="destination-one")
        second_source = Source(name="forecast-two", s3_bucket="two", aws_region="us-east-1",
                               destination_bucket="destination-two")
        first = Wave(source=first_source, name="first", max_bytes=10, restore_days=1,
                     restore_tier="BULK", status="RESTORED")
        second = Wave(source=second_source, name="second", max_bytes=10, restore_days=1,
                      restore_tier="BULK", status="RESTORED")
        session.add_all([first_source, second_source, first, second]); session.flush()
        session.add_all([
            ObjectRecord(source_id=first_source.id, wave_id=first.id, object_key="first.bin",
                         size_bytes=110_000_000_000, state=ObjectState.RESTORED,
                         restore_expires_at=now + timedelta(hours=3)),
            ObjectRecord(source_id=second_source.id, wave_id=second.id, object_key="second.bin",
                         size_bytes=110_000_000_000, state=ObjectState.RESTORED,
                         restore_expires_at=now + timedelta(hours=4)),
        ])
        session.commit()
        forecast = main.global_continuous_lane_forecast(session, now=now)

    assert forecast["basis"] == "CONFIGURED_LINK_LIMIT"
    assert [row["wave_name"] for row in forecast["waves"]] == ["first", "second"]
    assert forecast["waves"][1]["predicted_remaining_seconds"] == 2 * forecast["waves"][0]["predicted_remaining_seconds"]


def test_completed_wave_retires_its_latest_failed_task_from_actionable_observability():
    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine)
    with Session() as session:
        source = Source(name="completed-failure", s3_bucket="source", aws_region="us-east-1",
                        destination_bucket="destination")
        wave = Wave(source=source, name="completed", max_bytes=1, restore_days=1,
                    restore_tier="BULK", status="COMPLETED")
        session.add_all([source, wave]); session.flush()
        session.add(Task(wave_id=wave.id, kind="TRANSFER_CONTINUOUS", state=TaskState.FAILED,
                         error="historic pool exhaustion"))
        session.commit()
        assert observability(session)["tasks"]["failed"] == 0
        assert operations_overview(session)["tasks"]["ACTIONABLE_FAILED"] == 0


def test_completed_wave_records_recovered_task_evidence_without_erasing_the_failure():
    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine)
    with Session() as session:
        source = Source(name="recover-evidence", s3_bucket="source", aws_region="us-east-1",
                        destination_bucket="destination")
        wave = Wave(source=source, name="wave", max_bytes=1, restore_days=1,
                    restore_tier="BULK", status="TRANSFER_DRAINING")
        session.add_all([source, wave]); session.flush()
        session.add_all([
            ObjectRecord(source_id=source.id, wave_id=wave.id, object_key="object", size_bytes=1,
                         state=ObjectState.TRANSFERRED),
            Task(wave_id=wave.id, kind="TRANSFER_CONTINUOUS", state=TaskState.FAILED,
                 error="historic transient failure"),
        ])
        session.commit()
        real_worker.reconcile_continuous_source_waves(session, source)
        assert wave.status == "COMPLETED"
        assert session.scalar(select(Task.id).where(Task.wave_id == wave.id,
                                                     Task.state == TaskState.FAILED)) is not None
        assert session.scalar(select(Event.id).where(Event.wave_id == wave.id,
                                                      Event.kind == "TASK_FAILURE_RECOVERED")) is not None


def test_wave_reconciliation_uses_bounded_existence_reads_for_large_backlogs():
    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    with sessionmaker(bind=engine)() as session:
        source = Source(name="bounded-reconcile", s3_bucket="source", aws_region="us-east-1",
                        destination_bucket="destination")
        wave = Wave(source=source, name="active-wave", max_bytes=1, restore_days=1,
                    restore_tier="BULK", status="TRANSFER_DRAINING")
        session.add_all([source, wave]); session.flush()
        session.add(ObjectRecord(source_id=source.id, wave_id=wave.id, object_key="pending",
                                 size_bytes=1, state=ObjectState.WAVE_ASSIGNED))
        session.flush()
        statements = []
        def capture(_connection, _cursor, statement, _parameters, _context, _many):
            statements.append(statement.lower())
        event.listen(engine, "before_cursor_execute", capture)
        try:
            real_worker.reconcile_continuous_source_waves(session, source)
        finally:
            event.remove(engine, "before_cursor_execute", capture)
        assert wave.status == "TRANSFER_DRAINING"
        assert not any("count(objects.id)" in statement for statement in statements)
        assert any("from objects" in statement and "limit" in statement for statement in statements)


def test_lane_reconciliation_preserves_verified_wave_and_retires_its_dispatcher():
    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine)
    with Session() as session:
        source = Source(name="audited-source", s3_bucket="source", aws_region="us-east-1",
                        destination_bucket="destination")
        wave = Wave(source=source, name="audited-wave", max_bytes=1, restore_days=1,
                    restore_tier="BULK", status="VERIFIED")
        session.add_all([source, wave]); session.flush()
        session.add(ObjectRecord(source_id=source.id, wave_id=wave.id, object_key="object",
                                 size_bytes=1, state=ObjectState.VERIFIED,
                                 integrity_verified_at=datetime.now(timezone.utc)))
        dispatcher = Task(wave_id=wave.id, kind="TRANSFER_CONTINUOUS", state=TaskState.READY)
        session.add(dispatcher); session.commit()

        real_worker.reconcile_continuous_source_waves(session, source)

        assert wave.status == "VERIFIED"
        assert dispatcher.state == TaskState.SUCCEEDED


def test_deep_audit_status_repair_requires_succeeded_task_and_complete_object_evidence():
    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine)
    now = datetime.now(timezone.utc)
    with Session() as session:
        source = Source(name="repair-audit", s3_bucket="source", aws_region="us-east-1",
                        destination_bucket="destination")
        repaired = Wave(source=source, name="repaired", max_bytes=1, restore_days=1,
                        restore_tier="BULK", status="COMPLETED")
        untouched = Wave(source=source, name="ordinary", max_bytes=1, restore_days=1,
                         restore_tier="BULK", status="COMPLETED")
        session.add_all([source, repaired, untouched]); session.flush()
        session.add_all([
            ObjectRecord(source_id=source.id, wave_id=repaired.id, object_key="audited", size_bytes=10,
                         state=ObjectState.VERIFIED, integrity_verified_at=now,
                         audit_started_at=now - timedelta(minutes=2), audit_progress_bytes=10),
            ObjectRecord(source_id=source.id, wave_id=untouched.id, object_key="delivered", size_bytes=10,
                         state=ObjectState.TRANSFERRED),
            Task(wave_id=repaired.id, kind="VERIFY_WAVE", state=TaskState.SUCCEEDED,
                 created_at=now - timedelta(minutes=3)),
        ])
        session.add(Event(source_id=source.id, wave_id=repaired.id,
                          kind="INTEGRITY_VERIFICATION_COMPLETED",
                          message="completed", created_at=now))
        session.commit()

        assert repair_completed_deep_audit_statuses(session) == 1
        session.commit()
        assert repaired.status == "VERIFIED"
        assert untouched.status == "COMPLETED"
        assert repair_completed_deep_audit_statuses(session) == 0

        history = deep_audits(session=session)
        assert history["active"] == 0 and history["completed"] == 1
        assert history["audits"][0]["task_state"] == TaskState.SUCCEEDED
        assert history["audits"][0]["project_name"] == "repair-audit"
        assert history["audits"][0]["objects_checked"] == 1
        assert history["audits"][0]["completed_at"].replace(tzinfo=timezone.utc) == now
        assert history["audits"][0]["elapsed_seconds"] == 120
        preview = source_deep_audit_preview(source.id, session=session)
        assert preview["wave_names"] == ["ordinary"]
        assert "repaired" not in preview["wave_names"]


def test_active_deep_audit_remains_visible_during_lane_reconciliation():
    from app.main import list_waves, repair_active_deep_audit_statuses

    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine)
    with Session() as session:
        source = Source(name="queued-audit", s3_bucket="source", aws_region="us-east-1",
                        destination_bucket="destination")
        wave = Wave(source=source, name="queued-wave", max_bytes=1, restore_days=1,
                    restore_tier="BULK", status="COMPLETED")
        session.add_all([source, wave]); session.flush()
        session.add_all([
            ObjectRecord(source_id=source.id, wave_id=wave.id, object_key="object",
                         size_bytes=1, state=ObjectState.TRANSFERRED),
            Task(wave_id=wave.id, kind="VERIFY_WAVE", state=TaskState.READY),
        ])
        session.commit()

        # The API must reflect durable task truth even before the persisted
        # lifecycle repair runs.
        assert list_waves(source.id, session=session)[0]["status"] == "VERIFICATION_QUEUED"

        assert repair_active_deep_audit_statuses(session) == 1
        session.commit()
        assert wave.status == "VERIFICATION_QUEUED"

        # Ordinary continuous-lane reconciliation must not overwrite the
        # active audit with the transfer terminal state.
        real_worker.reconcile_continuous_source_waves(session, source)
        assert wave.status == "VERIFICATION_QUEUED"


def test_list_waves_preserves_aws_totals_and_counts_only_delivered_oci_objects():
    from app.main import list_waves

    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine)
    with Session() as session:
        source = Source(name="wave-cloud-progress", s3_bucket="source", aws_region="us-east-1",
                        destination_bucket="destination")
        wave = Wave(source=source, name="progress-wave", max_bytes=600, restore_days=1,
                    restore_tier="BULK", status="TRANSFERRING")
        session.add_all([source, wave])
        session.flush()
        session.add_all([
            ObjectRecord(source_id=source.id, wave_id=wave.id, object_key="copied",
                         size_bytes=100, state=ObjectState.TRANSFERRED),
            ObjectRecord(source_id=source.id, wave_id=wave.id, object_key="verified",
                         size_bytes=200, state=ObjectState.VERIFIED),
            ObjectRecord(source_id=source.id, wave_id=wave.id, object_key="pending",
                         size_bytes=300, state=ObjectState.WAVE_ASSIGNED),
        ])
        session.commit()

        result = list_waves(source.id, session=session)[0]
        assert (result["objects"], result["bytes"]) == (3, 600)
        assert (result["transferred_objects"], result["transferred_bytes"]) == (2, 300)

def test_deep_audit_queue_orders_running_waiting_then_completed():
    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine)
    now = datetime.now(timezone.utc)
    with Session() as session:
        project = MigrationProject(name="Audit project")
        source = Source(name="audit-source", s3_bucket="source", aws_region="us-east-1",
                        destination_bucket="destination", migration_project=project)
        completed = Wave(source=source, name="completed", max_bytes=1, restore_days=1,
                         restore_tier="BULK", status="VERIFIED")
        waiting = Wave(source=source, name="waiting", max_bytes=1, restore_days=1,
                       restore_tier="BULK", status="VERIFICATION_QUEUED")
        running = Wave(source=source, name="running", max_bytes=1, restore_days=1,
                       restore_tier="BULK", status="VERIFICATION_QUEUED")
        session.add_all([project, source, completed, waiting, running]); session.flush()
        for wave in (completed, waiting, running):
            session.add(ObjectRecord(source_id=source.id, wave_id=wave.id,
                                     object_key=wave.name, size_bytes=1,
                                     state=(ObjectState.VERIFIED if wave is completed
                                            else ObjectState.TRANSFERRED),
                                     integrity_verified_at=(now if wave is completed else None)))
        session.add_all([
            Task(wave_id=completed.id, kind="VERIFY_WAVE", state=TaskState.SUCCEEDED),
            Task(wave_id=waiting.id, kind="VERIFY_WAVE", state=TaskState.READY),
            Task(wave_id=running.id, kind="VERIFY_WAVE", state=TaskState.RUNNING,
                 worker_id="raikou-test", lease_expires_at=now + timedelta(minutes=5)),
        ])
        session.add(Event(source_id=source.id, wave_id=completed.id,
                          kind="INTEGRITY_VERIFICATION_COMPLETED",
                          message="completed", created_at=now))
        session.commit()

        result = deep_audits(session=session)
        assert [item["wave_name"] for item in result["audits"]] == [
            "running", "waiting", "completed",
        ]
        assert {item["project_name"] for item in result["audits"]} == {"Audit project"}


def test_deep_audit_queue_pause_and_resume_preserves_fifo_work():
    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine)
    with Session() as session:
        source = Source(name="audit-control", s3_bucket="source", aws_region="us-east-1",
                        destination_bucket="destination")
        first = Wave(source=source, name="first", max_bytes=1, restore_days=1,
                     restore_tier="BULK", status="VERIFICATION_QUEUED")
        second = Wave(source=source, name="second", max_bytes=1, restore_days=1,
                      restore_tier="BULK", status="VERIFICATION_QUEUED")
        session.add_all([source, first, second]); session.flush()
        session.add_all([
            Task(wave_id=first.id, kind="VERIFY_WAVE", state=TaskState.RUNNING,
                 worker_id="raikou-kai", lease_expires_at=datetime.now(timezone.utc) + timedelta(minutes=5)),
            Task(wave_id=second.id, kind="VERIFY_WAVE", state=TaskState.READY),
        ])
        session.commit()

        paused = pause_deep_audit_queue(session)
        assert paused == {"queue_paused": True, "paused": 2}
        assert {task.state for task in session.scalars(select(Task).where(Task.kind == "VERIFY_WAVE"))} == {TaskState.PAUSED}
        assert deep_audits(session=session)["queue_paused"] is True

        resumed = resume_deep_audit_queue(session)
        assert resumed == {"queue_paused": False, "resumed": 2}
        tasks = list(session.scalars(select(Task).where(Task.kind == "VERIFY_WAVE").order_by(Task.id)))
        assert [task.state for task in tasks] == [TaskState.READY, TaskState.READY]
        assert [task.worker_id for task in tasks] == [None, None]
        assert deep_audits(session=session)["queue_paused"] is False


def test_continuous_transfer_drain_stops_admission_without_losing_queued_work():
    import app.main as main

    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine)
    with Session() as session:
        source = Source(name="transfer-drain", s3_bucket="source", aws_region="us-east-1",
                        destination_bucket="destination")
        wave = Wave(source=source, name="drain-wave", max_bytes=1, restore_days=1,
                    restore_tier="BULK", status="RESTORED")
        session.add_all([source, wave]); session.flush()
        session.add(Task(wave_id=wave.id, kind="TRANSFER_CONTINUOUS", state=TaskState.READY))
        session.add(TransferQueueItem(source_id=source.id, wave_id=wave.id, object_id=1,
                                      size_bytes=1, state=TransferQueueState.READY))
        session.commit()

        drained = main.request_continuous_transfer_drain(session, source.id)
        assert drained["state"] == "DRAINED"
        assert session.get(TransferQueueItem, 1).state == TransferQueueState.READY
        assert session.scalar(select(Task.state).where(Task.kind == "TRANSFER_CONTINUOUS")) == TaskState.PAUSED
        assert main.continuous_transfer_drain_requested(session, source.id) is True

        resumed = main.resume_continuous_transfer_drain(session, source.id)
        assert resumed["resumed"] == 1
        assert session.scalar(select(Task.state).where(Task.kind == "TRANSFER_CONTINUOUS")) == TaskState.READY


def test_project_transfer_drain_preserves_source_waves_and_blocks_admission_for_all_sources():
    import app.main as main

    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine)
    with Session() as session:
        project = MigrationProject(name="drain-project")
        first = Source(name="project-drain-one", s3_bucket="one", aws_region="us-east-1",
                       destination_bucket="oci-one", migration_project=project)
        second = Source(name="project-drain-two", s3_bucket="two", aws_region="us-east-1",
                        destination_bucket="oci-two", migration_project=project)
        without_waves = Source(name="project-drain-empty", s3_bucket="empty", aws_region="us-east-1",
                               destination_bucket="oci-empty", migration_project=project)
        session.add_all([project, first, second, without_waves]); session.flush()
        waves = [Wave(source=first, name="one-wave", max_bytes=1, restore_days=1, restore_tier="BULK", status="RESTORED"),
                 Wave(source=second, name="two-wave", max_bytes=1, restore_days=1, restore_tier="BULK", status="RESTORED")]
        session.add_all(waves); session.flush()
        for source, wave in zip([first, second], waves):
            session.add(Task(wave_id=wave.id, kind="TRANSFER_CONTINUOUS", state=TaskState.READY))
            session.add(TransferQueueItem(source_id=source.id, project_id=project.id, wave_id=wave.id,
                                          object_id=wave.id, size_bytes=1, state=TransferQueueState.READY))
        session.commit()

        drained = main.request_continuous_transfer_drain(session, project_id=project.id)
        assert drained["scope"] == "PROJECT"
        assert drained["state"] == "DRAINED"
        assert all(task.state == TaskState.PAUSED for task in session.scalars(select(Task)))
        assert main.continuous_transfer_drain_requested(session, first.id) is True
        assert main.continuous_transfer_drain_requested(session, second.id) is True
        project_waves = main.list_project_waves(project.id, session=session)
        assert len(project_waves["waves"]) == 2
        assert project_waves["transfer_drain"]["blocked_by_global"] is False
        assert [source["name"] for source in project_waves["sources"]] == [
            "project-drain-one", "project-drain-two"
        ]

        resumed = main.resume_continuous_transfer_drain(session, project_id=project.id)
        assert resumed["scope"] == "PROJECT"
        assert resumed["resumed"] == 2


def test_project_transfer_control_exposes_a_global_drain_as_the_effective_blocker():
    import app.main as main

    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine)
    with Session() as session:
        project = MigrationProject(name="global-drain-project")
        source = Source(name="global-drain-source", s3_bucket="source", aws_region="us-east-1",
                        destination_bucket="destination", migration_project=project)
        session.add_all([project, source])
        session.commit()

        main.request_continuous_transfer_drain(session)
        project_waves = main.list_project_waves(project.id, session=session)

        assert project_waves["transfer_drain"]["requested"] is False
        assert project_waves["transfer_drain"]["blocked_by_global"] is True


def _prepare_executive_contract_point(session):
    """These HTTP assertions consume the background-produced point, not SQL totals."""
    from app import console_read_models as producer, executive_export_policy, maintenance
    from app import executive_summary_automation
    from test_console_read_models import settle
    for source in session.scalars(select(Source)):
        source.status = 'DISCOVERED'
        source.discovery_completed_at = real_worker.utcnow()
    session.commit()
    with session.bind.begin() as c:
        producer.install(c); executive_export_policy.install(c); maintenance.locked_control(c)
    assert executive_summary_automation.prepare(session.bind)
    settle(session.bind)


def test_project_executive_summary_reports_inventory_and_delivered_oci_evidence():
    import app.main as main
    from fastapi.responses import Response

    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine)
    with Session() as session:
        project = MigrationProject(name="Executive")
        source = Source(name="executive-source", s3_bucket="aws-bucket", aws_region="us-east-1",
                        destination_bucket="oci-bucket", migration_project=project)
        session.add_all([project, source]); session.flush()
        session.add_all([
            ObjectRecord(source_id=source.id, object_key="done", size_bytes=100,
                         storage_class="STANDARD", state=ObjectState.TRANSFERRED),
            ObjectRecord(source_id=source.id, object_key="pending", size_bytes=300,
                         storage_class="GLACIER", state=ObjectState.DISCOVERED),
        ])
        session.commit()

        _prepare_executive_contract_point(session)
        report = main.migration_project_executive_summary(project.id, session=session)

        assert report["source_count"] == 1
        assert report["total_files"] == 2 and report["total_size_bytes"] == 400
        assert report["total_oci_files"] == 1
        assert report["total_oci_size_bytes"] == 100
        assert report["total_copied_percentage"] == 25.0
        assert report["sources"][0]["oci"]["bucket_files"] == 1
        assert report["sources"][0]["oci"]["bucket_tier"] == "STANDARD"
        assert report["sources"][0]["percentage"] == {"files": 50.0, "size": 25.0}
        first_response = Response()
        first = main.migration_project_executive_summary(
            project.id, session=session, request=SimpleNamespace(headers={}),
            response=first_response,
        )
        assert first == report and first_response.headers["ETag"]
        unchanged_response = Response()
        assert main.migration_project_executive_summary(
            project.id, session=session,
            request=SimpleNamespace(headers={"if-none-match": first_response.headers["ETag"]}),
            response=unchanged_response,
        ) is None
        assert unchanged_response.status_code == 304
        pending = session.scalar(select(ObjectRecord).where(ObjectRecord.object_key == "pending"))
        pending.state = ObjectState.TRANSFERRED
        session.commit()
        from test_console_read_models import settle
        settle(engine)
        changed_response = Response()
        changed = main.migration_project_executive_summary(
            project.id, session=session,
            request=SimpleNamespace(headers={"if-none-match": first_response.headers["ETag"]}),
            response=changed_response,
        )
        assert changed_response.status_code == 200
        assert changed_response.headers["ETag"] != first_response.headers["ETag"]
        assert changed["sources"][0]["percentage"]["size"] == 100.0
        assert changed["total_oci_size_bytes"] == 400
        assert changed["total_copied_percentage"] == 100.0


@pytest.mark.parametrize("present_bytes,pending_bytes", [(42, 0), (10, 90), (0, 100)])
def test_project_executive_summary_includes_confirmed_preexisting_oci_objects(present_bytes, pending_bytes):
    import csv
    from io import StringIO
    import app.main as main

    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    with sessionmaker(bind=engine)() as session:
        project = MigrationProject(name="Preexisting executive")
        source = Source(name="preexisting", s3_bucket="source", aws_region="us-east-1",
                        destination_bucket="destination", migration_project=project,
                        status="DISCOVERED",
                        destination_validation_status="DIFFERENT" if pending_bytes else "VALID")
        session.add(source)
        session.flush()
        if present_bytes:
            session.add(ObjectRecord(
                source_id=source.id, object_key="confirmed", size_bytes=present_bytes,
                state=ObjectState.PRESENT_IN_DESTINATION,
                delivery_integrity_status="OCI_PREEXISTING",
                delivery_integrity_verified_at=main.utcnow(),
            ))
        if pending_bytes:
            session.add(ObjectRecord(source_id=source.id, object_key="missing",
                                     size_bytes=pending_bytes, state=ObjectState.DISCOVERED))
        session.add(ObjectRecord(
            source_id=source.id, object_key="historical", size_bytes=1000,
            state=ObjectState.PRESENT_IN_DESTINATION, is_current_revision=False,
        ))
        session.commit()

        _prepare_executive_contract_point(session)
        report = main.migration_project_executive_summary(project.id, session=session)
        row = report["sources"][0]
        expected_files = int(bool(present_bytes))
        expected_percentage = present_bytes / (present_bytes + pending_bytes) * 100
        assert report["total_size_bytes"] == present_bytes + pending_bytes
        assert report["total_oci_size_bytes"] == row["oci"]["bucket_size_bytes"] == present_bytes
        assert report["total_oci_files"] == row["oci"]["bucket_files"] == expected_files
        assert report["total_copied_percentage"] == row["percentage"]["size"] == expected_percentage
        response = main.export_migration_project_executive_summary(project.id, session=session)
        assert response.status_code == 303
        assert response.headers['location'] == f'/?executive_csv_project={project.id}'


def test_project_executive_summary_copied_percentage_is_weighted_by_bytes():
    import app.main as main

    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine)
    with Session() as session:
        project = MigrationProject(name="Weighted executive")
        large = Source(name="weighted-large", s3_bucket="large", aws_region="us-east-1",
                       destination_bucket="oci-large", migration_project=project)
        small = Source(name="weighted-small", s3_bucket="small", aws_region="us-east-1",
                       destination_bucket="oci-small", migration_project=project)
        session.add_all([project, large, small])
        session.flush()
        session.add_all([
            ObjectRecord(source_id=large.id, object_key="pending", size_bytes=900,
                         storage_class="STANDARD", state=ObjectState.DISCOVERED),
            ObjectRecord(source_id=small.id, object_key="delivered", size_bytes=100,
                         storage_class="STANDARD", state=ObjectState.TRANSFERRED),
        ])
        session.commit()

        _prepare_executive_contract_point(session)
        report = main.migration_project_executive_summary(project.id, session=session)

        assert report["total_size_bytes"] == 1000
        assert report["total_oci_size_bytes"] == 100
        assert report["total_oci_files"] == 1
        assert report["total_copied_percentage"] == 10.0
        assert [row["percentage"]["size"] for row in report["sources"]] == [0.0, 100.0]


def test_project_executive_summary_legacy_csv_opens_the_manual_workflow():
    import csv
    from io import StringIO
    import app.main as main

    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine)
    with Session() as session:
        project = MigrationProject(name="Executive export")
        source = Source(name="export-source", s3_bucket="aws-bucket", aws_region="us-east-1",
                        destination_bucket="oci-bucket", migration_project=project)
        session.add_all([project, source])
        session.flush()
        session.add(ObjectRecord(source_id=source.id, object_key="done", size_bytes=100,
                                 storage_class="STANDARD", state=ObjectState.TRANSFERRED))
        session.commit()

        response = main.export_migration_project_executive_summary(project.id, session=session)
        assert response.status_code == 303
        assert response.headers['location'] == f'/?executive_csv_project={project.id}'


def test_verify_wave_execution_renews_its_task_lease():
    worker = (Path(__file__).resolve().parents[1] / "app/real_worker.py").read_text(encoding="utf-8")
    dispatch = worker[worker.index('elif task.kind == "VERIFY_WAVE"'):worker.index('else: raise RuntimeError', worker.index('elif task.kind == "VERIFY_WAVE"'))]
    assert "with task_lease_heartbeat(task.id, settings.task_lease_seconds)" in dispatch


def test_cloud_readiness_is_scoped_to_active_sources_in_the_selected_project():
    main = (Path(__file__).resolve().parents[1] / "app/main.py").read_text(encoding="utf-8")
    readiness = main[main.index('@app.get("/api/readiness")'):main.index('@app.get("/api/operations")')]
    assert "project_id: int | None = None" in readiness
    assert "Source.archived_at.is_(None)" in readiness
    assert "Source.migration_project_id == project.id" in readiness
    assert ".join(Source, Source.aws_connection_id == AwsConnection.id)" in readiness
    assert "select(Source.destination_bucket).where(*source_scope).distinct()" in readiness


def test_graceful_deep_audit_release_preserves_attempt_budget_and_checkpoint():
    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine)
    with Session() as session:
        source = Source(name="audit-shutdown", s3_bucket="source", aws_region="us-east-1",
                        destination_bucket="destination")
        wave = Wave(source=source, name="wave", max_bytes=1, restore_days=1,
                    restore_tier="BULK", status="VERIFICATION_QUEUED")
        session.add_all([source, wave]); session.flush()
        task = Task(wave_id=wave.id, kind="VERIFY_WAVE", state=TaskState.RUNNING,
                    worker_id="raikou-test", attempts=3,
                    available_at=datetime(2026, 9, 25, tzinfo=timezone.utc),
                    lease_expires_at=datetime.now(timezone.utc) + timedelta(minutes=5))
        session.add(task); session.commit()

        real_worker.release_task_for_graceful_shutdown(
            session, task, "controlled release at a durable audit boundary"
        )

        assert task.state == TaskState.READY
        assert task.worker_id is None and task.lease_expires_at is None
        assert task.attempts == 2
        assert real_worker._utc_timestamp(task.available_at) == datetime(
            2026, 9, 25, tzinfo=timezone.utc
        )
        assert task.error is None
        assert session.scalar(select(Event.id).where(
            Event.kind == "TASK_RELEASED_FOR_GRACEFUL_SHUTDOWN",
            Event.wave_id == wave.id,
        )) is not None


def test_restore_forecast_confidence_covers_total_duration_not_only_spread():
    from app.main import restore_forecast_confidence_seconds

    assert restore_forecast_confidence_seconds(48 * 3600, 48 * 3600) == 17_280
    assert restore_forecast_confidence_seconds(12 * 3600, 12 * 3600) == 4_320
    assert restore_forecast_confidence_seconds(0, 0) == 0


def test_completed_wave_reanchors_live_continuous_dispatcher_to_pending_source_work():
    """A completed historical anchor must not make Raiju look stuck or stop the lane."""
    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine)
    with Session() as session:
        source = Source(name="reanchor-source", s3_bucket="source", aws_region="us-east-1",
                        destination_bucket="destination")
        completed = Wave(source=source, name="finished", max_bytes=1, restore_days=1,
                         restore_tier="BULK", status="COMPLETED")
        pending = Wave(source=source, name="pending", max_bytes=1, restore_days=1,
                       restore_tier="BULK", status="TRANSFER_DRAINING")
        session.add_all([source, completed, pending]); session.flush()
        obj = ObjectRecord(source_id=source.id, wave_id=pending.id, object_key="pending.bin",
                           size_bytes=1, state=ObjectState.RESTORED)
        session.add(obj); session.flush()
        session.add(TransferQueueItem(source_id=source.id, wave_id=pending.id, object_id=obj.id,
                                      size_bytes=1, state=TransferQueueState.READY))
        task = Task(wave_id=completed.id, kind="TRANSFER_CONTINUOUS", state=TaskState.RUNNING,
                    worker_id="raiju-test")
        session.add(task); session.commit()

        reconciled = real_worker.reconcile_completed_continuous_task_anchors(session, source)

        assert reconciled == 1
        assert task.state == TaskState.RUNNING and task.wave_id == pending.id
        assert task.error is None
        assert session.scalar(select(Event.id).where(
            Event.kind == "CONTINUOUS_TRANSFER_DISPATCHER_REANCHORED",
            Event.wave_id == pending.id,
        )) is not None


def test_observability_details_exposes_failure_evidence_on_demand():
    import app.main as main
    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine)
    now = datetime.now(timezone.utc)
    with Session() as session:
        source = Source(name="failure-source", s3_bucket="source", aws_region="us-east-1",
                        destination_bucket="destination")
        wave = Wave(name="failure-wave", max_bytes=1, restore_days=1,
                    restore_tier="BULK", status="FAILED", source=source)
        session.add_all([source, wave]); session.flush()
        session.add(Event(source_id=source.id, wave_id=wave.id, kind="TRANSFER_FAILED",
                          message="provider timeout", created_at=now))
        session.add(Task(wave_id=wave.id, kind="TRANSFER_CONTINUOUS", state=TaskState.SUCCEEDED,
                         attempts=1, available_at=now + timedelta(seconds=5),
                         created_at=now + timedelta(seconds=5)))
        session.commit()

        result = main.observability_details("failures_24h", session=session)
        summary = main.observability(session)

    assert result["indicator"] == "failures_24h"
    assert result["rows"][0]["source"] == "failure-source"
    assert result["rows"][0]["wave"] == "failure-wave"
    assert result["rows"][0]["message"] == "provider timeout"
    assert result["rows"][0]["status"] == "RECOVERED"
    assert summary["events"]["failures_last_24h"] == 0


def test_dynamic_reforecast_event_rate_limit_preserves_first_and_periodic_evidence():
    import app.main as main
    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine)
    reference = datetime(2026, 9, 16, 12, 0, tzinfo=timezone.utc)
    with Session() as session:
        source = Source(name="forecast-events", s3_bucket="source", aws_region="us-east-1",
                        destination_bucket="destination")
        wave = Wave(name="forecast-wave", max_bytes=1, restore_days=1,
                    restore_tier="BULK", status="RESTORE_SCHEDULED", source=source)
        session.add_all([source, wave]); session.flush()
        assert main.dynamic_reforecast_event_due(session, wave.id, reference)
        session.add(Event(source_id=source.id, wave_id=wave.id,
                          kind="DYNAMIC_WAVE_REPLANNED", message="first", created_at=reference))
        session.commit()
        assert not main.dynamic_reforecast_event_due(session, wave.id, reference + timedelta(minutes=59))
        assert main.dynamic_reforecast_event_due(session, wave.id, reference + timedelta(minutes=60))


def test_schedule_hysteresis_uses_fifteen_minutes_or_five_percent():
    import app.main as main

    reference = datetime(2026, 9, 24, 12, 0, tzinfo=timezone.utc)
    # Five percent of a 24-hour wave is 72 minutes, larger than the absolute
    # 15-minute floor.
    assert not main.materially_changed_schedule(
        reference, reference + timedelta(minutes=60), 24 * 3600
    )
    assert main.materially_changed_schedule(
        reference, reference + timedelta(minutes=73), 24 * 3600
    )
    # A short forecast still receives the absolute floor.
    assert not main.materially_changed_schedule(
        reference, reference + timedelta(minutes=14), 3600
    )
    assert main.materially_changed_schedule(
        reference, reference + timedelta(minutes=15), 3600
    )


def test_dynamic_pipeline_replan_summary_is_rate_limited_per_source():
    import app.main as main
    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine)
    reference = datetime(2026, 9, 16, 12, 0, tzinfo=timezone.utc)
    with Session() as session:
        source = Source(name="pipeline-events", s3_bucket="source", aws_region="us-east-1",
                        destination_bucket="destination")
        session.add(source); session.flush()
        assert main.dynamic_pipeline_replan_event_due(session, source.id, reference)
        session.add(Event(source_id=source.id, kind="DYNAMIC_PIPELINE_REPLANNED",
                          message="first", created_at=reference))
        session.commit()
        assert not main.dynamic_pipeline_replan_event_due(session, source.id, reference + timedelta(minutes=59))
        assert main.dynamic_pipeline_replan_event_due(session, source.id, reference + timedelta(minutes=60))


def test_observability_details_uses_unambiguous_joins_for_task_and_object_evidence():
    import app.main as main
    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine)
    now = datetime.now(timezone.utc)
    with Session() as session:
        source = Source(name="evidence-source", s3_bucket="source", aws_region="us-east-1",
                        destination_bucket="destination")
        wave = Wave(name="evidence-wave", max_bytes=10, restore_days=1,
                    restore_tier="BULK", status="RESTORED", source=source)
        session.add_all([source, wave]); session.flush()
        session.add(Task(wave_id=wave.id, kind="TRANSFER_CONTINUOUS", state=TaskState.FAILED,
                         attempts=1, error="transfer failure", available_at=now))
        session.add(ObjectRecord(source_id=source.id, wave_id=wave.id, object_key="large.bin",
                                 size_bytes=10, state=ObjectState.TRANSFERRING,
                                 multipart_upload_id="upload-1", transfer_started_at=now,
                                 transfer_progress_at=now - timedelta(minutes=11)))
        session.commit()

        failed = main.observability_details("failed_tasks", session=session)
        multipart = main.observability_details("multipart_checkpoints", session=session)
        stalled = main.observability_details("stalled_transfers", session=session)

    assert failed["rows"][0]["wave"] == "evidence-wave"
    assert multipart["rows"][0]["message"] == "large.bin"
    assert stalled["rows"][0]["message"] == "large.bin"


def test_repeated_failure_indicator_excludes_polling_and_superseded_tasks():
    import app.main as main

    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    with sessionmaker(bind=engine)() as session:
        source = Source(name="repeated-failure", s3_bucket="source", aws_region="us-east-1",
                        destination_bucket="destination")
        session.add(source)
        session.flush()
        repeated = Wave(source_id=source.id, name="repeated", max_bytes=1,
                        restore_days=1, restore_tier="BULK", status="RESTORED")
        polling = Wave(source_id=source.id, name="polling", max_bytes=1,
                       restore_days=1, restore_tier="BULK", status="RESTORING")
        recovered = Wave(source_id=source.id, name="recovered", max_bytes=1,
                         restore_days=1, restore_tier="BULK", status="RESTORED")
        lease_recovered = Wave(source_id=source.id, name="lease-recovered", max_bytes=1,
                               restore_days=1, restore_tier="BULK", status="RESTORED")
        session.add_all([repeated, polling, recovered, lease_recovered])
        session.flush()
        session.add_all([
            Task(wave_id=repeated.id, kind="TRANSFER_CONTINUOUS", state=TaskState.READY,
                 attempts=3, failure_count=3, error="transient failure"),
            Task(wave_id=polling.id, kind="POLL_RESTORE", state=TaskState.READY,
                 attempts=30, failure_count=30, error="last poll failed"),
            Task(wave_id=recovered.id, kind="TRANSFER_CONTINUOUS", state=TaskState.FAILED,
                 attempts=4, failure_count=4, error="old failure"),
            Task(wave_id=lease_recovered.id, kind="TRANSFER_CONTINUOUS", state=TaskState.READY,
                 attempts=8, failure_count=1, error="only one failure"),
        ])
        session.flush()
        session.add(Task(wave_id=recovered.id, kind="VERIFY_WAVE", state=TaskState.READY,
                         attempts=0, error=None))
        session.commit()

        data = main.observability(session=session)
        details = main.observability_details("repeated_failures", session=session)
        assert data["tasks"]["repeated_failures"] == 1
        assert len(details["rows"]) == 1
        assert details["rows"][0]["wave"] == "repeated"
        assert details["rows"][0]["attempts"] == 3
        assert details["rows"][0]["failure_count"] == 3


def test_real_aws_clients_use_refreshable_assume_role_credentials():
    worker = Path("app/real_worker.py").read_text(encoding="utf-8")
    function = worker[worker.index("def aws_clients("):worker.index("\n\ndef worker_can_reclaim_lease")]
    assert "RefreshableCredentials.create_from_metadata" in function
    assert "refresh_using=refresh_assumed_role" in function
    assert 'method="sts-assume-role"' in function
    assert 'DurationSeconds=3600' in function
    assert "session = audited_session(" in function
    assert "botocore_session=botocore_session" in function


def test_completion_report_keeps_retry_evidence_without_repeated_payload():
    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine)
    now = datetime.now(timezone.utc)
    with Session() as session:
        settings = RuntimeSettings(id=1, max_throughput_mbps=100)
        source = Source(id=201, name="retry-evidence", s3_bucket="source", aws_region="us-east-1",
                        destination_bucket="destination", status="DISCOVERED")
        wave = Wave(id=202, source_id=source.id, name="wave", max_bytes=100, restore_days=1,
                    restore_tier="BULK", status="COMPLETED", restore_observed_at=now,
                    last_restore_available_at=now + timedelta(seconds=10),
                    predicted_restore_complete_seconds=10)
        obj = ObjectRecord(id=203, source_id=source.id, wave_id=wave.id, object_key="one", size_bytes=100,
                           state=ObjectState.VERIFIED, transferred_at=now + timedelta(seconds=20),
                           delivery_integrity_status="OCI_ACCEPTED")
        item = TransferQueueItem(id=204, source_id=source.id, wave_id=wave.id, object_id=obj.id,
                                 size_bytes=100, state=TransferQueueState.TRANSFERRED, attempts=2,
                                 transferred_at=now + timedelta(seconds=20), available_at=now + timedelta(seconds=10))
        segment = TransferLaneSegment(id=205, source_id=source.id, wave_id=wave.id, queue_item_id=item.id,
                                      started_at=now + timedelta(seconds=10), completed_at=now + timedelta(seconds=20),
                                      bytes_transferred=100)
        session.add_all([settings, source, wave, obj, item, segment]); session.commit()
        report = source_completion_statistics(session, source, completed=True)
        assert report["telemetry"]["items_with_retry"] == 1
        assert report["telemetry"]["repeated_payload_bytes"] == 0


def test_raikou_resumes_from_a_conservative_productive_cohort_not_per_object_rate():
    from app.real_worker import _continuous_raiju_worker_count

    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine)
    with Session() as session:
        source = Source(id=211, name="marginal", s3_bucket="source", aws_region="us-east-1", destination_bucket="destination")
        settings = RuntimeSettings(id=1, continuous_transfer_min_marginal_gain_mbps=15)
        session.add_all([source, settings])
        session.add(TransferDispatchBatch(source_id=source.id, worker_target=5))
        session.add_all([
            ObjectRecord(source_id=source.id, object_key=f"object-{index}", size_bytes=20_000_000,
                         state=ObjectState.VERIFIED, transfer_elapsed_seconds=8,
                         transferred_at=datetime.now(timezone.utc))
            for index in range(5)
        ])
        session.commit()
        decision = _continuous_raiju_worker_count(session, source, 20, 110, settings=settings, details=True)
        assert decision["target"] == 5
        assert "resuming conservative productive cohort" in decision["reason"]
        assert decision["observed_lane_mbps"] == 0


def test_raikou_does_not_recreate_an_inflated_historic_target_after_restart(monkeypatch):
    from app.real_worker import _continuous_raiju_worker_count
    # This tests historical cohort recovery, not the test host's live load.
    # Resource-admission guards have their own explicit pressure scenarios.
    monkeypatch.setattr(real_worker, '_raiju_host_capacity', lambda *_a: real_worker.RaijuHostCapacity(
        effective_cap=16, factor=1.0, reason='fixed test capacity',
        memory_available_bytes=16*1024**3, memory_total_bytes=32*1024**3))

    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine)
    with Session() as session:
        source = Source(name="conservative-resume", s3_bucket="source", aws_region="us-east-1",
                        destination_bucket="destination")
        settings = RuntimeSettings(id=1, max_throughput_mbps=1100)
        wave = Wave(source=source, name="wave", max_bytes=1, restore_days=1,
                    restore_tier="BULK", status="TRANSFERRING")
        session.add_all([source, settings, wave]); session.flush()
        session.add(TransferDispatchBatch(source_id=source.id, wave_id=wave.id,
                                          worker_target=34, state="CLAIMED"))
        session.commit()
        decision = _continuous_raiju_worker_count(session, source, 100, 1100, settings=settings, details=True)
        assert decision["target"] == 8
        assert decision["observed_per_raiju_mbps"] == 0


def test_continuous_lane_allocates_fair_rate_when_large_first_claim_fills_later_slots():
    from app.real_worker import _continuous_new_stream_rate

    total = 1100 * 125000
    per_raiju = total / 4
    assert _continuous_new_stream_rate(total, 4) == per_raiju
    assert _continuous_new_stream_rate(total, 4, [per_raiju]) == per_raiju
    assert _continuous_new_stream_rate(total, 4, [per_raiju, per_raiju]) == per_raiju
    assert _continuous_new_stream_rate(total, 4, [per_raiju] * 3) == per_raiju


def test_wave_transfer_release_policy_is_durable_and_only_accepts_known_modes():
    assert "transfer_release_policy" in Wave.__table__.columns
    assert WaveCreate(name="wave", max_bytes=1, restore_days=1, restore_tier="BULK", transfer_release_policy="AFTER_ALL_RESTORED").transfer_release_policy == "AFTER_ALL_RESTORED"
    assert WaveCreate(name="wave", max_bytes=1, restore_days=1, restore_tier="BULK", transfer_release_policy="AS_OBJECTS_AVAILABLE").transfer_release_policy == "AS_OBJECTS_AVAILABLE"
    with pytest.raises(ValidationError):
        WaveCreate(name="wave", max_bytes=1, restore_days=1, restore_tier="BULK", transfer_release_policy="anything")


def test_source_scope_supports_multiple_non_overlapping_prefixes():
    assert normalize_source_prefixes(["Operational_test/", "Smoke_test/"]) == ["Operational_test/", "Smoke_test/"]
    with pytest.raises(Exception):
        normalize_source_prefixes(["Smoke_test/", "Smoke_test/nested/"])
    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine)
    with Session() as session:
        source = Source(name="multi-prefix", s3_bucket="source", aws_region="us-east-1", destination_bucket="destination")
        session.add(source); session.flush()
        session.add_all([SourcePrefix(id=1, source_id=source.id, prefix="Smoke_test/"), SourcePrefix(id=2, source_id=source.id, prefix="Operational_test/")])
        session.flush()
        assert source_key_in_scope(source, "Smoke_test/file.bin")
        assert source_key_in_scope(source, "Operational_test/file.bin")
        assert not source_key_in_scope(source, "Resilience_test/file.bin")


def test_source_selector_exposes_one_operational_status_per_source():
    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine)
    with Session() as session:
        connection = AwsConnection(label="selector", secret_ocid="ocid1.vaultsecret.oc1..selector",
                                   aws_account_id="123456789012", default_region="us-east-1",
                                   control_bucket="control")
        discovered = Source(id=901, name="discovered", s3_bucket="bucket-1", aws_region="us-east-1", destination_bucket="destination", status="DISCOVERED")
        queued = Source(id=902, name="queued", s3_bucket="bucket-2", aws_region="us-east-1", destination_bucket="destination", status="DISCOVERED")
        transferring = Source(id=903, name="transferring", s3_bucket="bucket-3", aws_region="us-east-1", destination_bucket="destination", status="DISCOVERED")
        restoring = Source(id=904, name="restoring", s3_bucket="bucket-4", aws_region="us-east-1", destination_bucket="destination", status="DISCOVERED")
        partial = Source(id=905, name="partial", s3_bucket="bucket-5", aws_region="us-east-1", destination_bucket="destination", status="DISCOVERED", destination_validation_status="DIFFERENT")
        for source in (discovered, queued, transferring, restoring, partial):
            source.aws_connection = connection
        session.add_all([discovered, queued, transferring, restoring, partial]); session.flush()
        session.add_all([
            Wave(id=901, source_id=queued.id, name="queued", max_bytes=1, restore_days=1, restore_tier="BULK", status="READY_FOR_RESTORE"),
            Wave(id=902, source_id=transferring.id, name="transferring", max_bytes=1, restore_days=1, restore_tier="BULK", status="TRANSFERRING"),
            Wave(id=903, source_id=restoring.id, name="restoring", max_bytes=1, restore_days=1, restore_tier="BULK", status="RESTORING"),
        ])
        session.add(ObjectRecord(source_id=discovered.id, object_key="current", size_bytes=15, is_current_revision=True))
        session.add(DynamicPipelineRun(id=905, source_id=restoring.id, status="IN_PROGRESS", scheduled_restores=True))
        session.commit()
        rows = list_sources(session)
        statuses = {row["name"]: row["operational_status"] for row in rows}
        assert statuses == {"discovered": "DISCOVERED", "queued": "QUEUED", "transferring": "TRANSFERRING", "restoring": "RESTORING", "partial": "PARTIAL"}
        discovered_row = next(row for row in rows if row["name"] == "discovered")
        assert discovered_row["inventory_size_bytes"] == 15
        restoring_row = next(row for row in rows if row["name"] == "restoring")
        assert restoring_row["inventory_status"] == "DISCOVERED"
        assert restoring_row["pipeline_status"] == "IN_PROGRESS"


def test_source_selector_keeps_deactivated_sources_visible_with_explicit_state():
    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine)
    with Session() as session:
        deactivated_at = datetime.now(timezone.utc)
        connection = AwsConnection(label="selector-history", secret_ocid="ocid1.vaultsecret.oc1..selector-history",
                                   aws_account_id="123456789012", default_region="us-east-1",
                                   control_bucket="control")
        source = Source(
            id=906, name="historical", s3_bucket="bucket-history",
            aws_region="us-east-1", destination_bucket="destination",
            status="ARCHIVED", archived_at=deactivated_at,
        )
        source.aws_connection = connection
        session.add(source)
        session.commit()

        row = next(item for item in list_sources(session) if item["id"] == source.id)

        assert row["status"] == "ARCHIVED"
        assert row["lifecycle_status"] == "DEACTIVATED"
        assert row["operational_status"] == "CONFIGURED"
        assert row["deactivated"] is True
        assert row["deactivated_at"].replace(tzinfo=timezone.utc) == deactivated_at

    app_source = Path("app/main.py").read_text(encoding="utf-8")
    assert '@app.post("/api/sources/{source_id}/deactivate")' in app_source
    assert 'source.archived_at = utcnow()' in app_source
    assert 'source.archived_at, source.status = utcnow(), "DEACTIVATED"' not in app_source


def test_compact_source_selector_avoids_inventory_aggregation_but_preserves_operational_state():
    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    with sessionmaker(bind=engine)() as session:
        connection = AwsConnection(label="compact-selector-connection", secret_ocid="ocid1.vaultsecret.oc1..compact-selector",
                                   aws_account_id="123456789012", default_region="us-east-1", control_bucket="control")
        source = Source(name="compact-selector", s3_bucket="source", aws_region="us-east-1", destination_bucket="destination", status="DISCOVERED")
        source.aws_connection = connection
        session.add(source); session.flush()
        session.add(ObjectRecord(source_id=source.id, object_key="large-inventory-object", size_bytes=123, state=ObjectState.DISCOVERED))
        session.commit()

        row = list_sources(session, compact=True)[0]
        source.discovery_size_bytes = 123
        session.commit()
        cached_row = list_sources(session, compact=True)[0]

    assert row["operational_status"] == "DISCOVERED"
    assert row["inventory_size_bytes"] is None
    assert cached_row["inventory_size_bytes"] == 123


def test_project_selector_lists_metadata_without_scanning_objects():
    import app.main as main

    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    with sessionmaker(bind=engine)() as session:
        session.add_all([MigrationProject(name="active"), MigrationProject(name="archived", archived_at=datetime.now(timezone.utc))])
        session.commit()
        statements = []
        def record(_connection, _cursor, statement, _parameters, _context, _executemany):
            statements.append(statement.lower())
        event.listen(engine, "before_cursor_execute", record)
        try:
            rows = main.list_migration_projects(selector=True, session=session)
        finally:
            event.remove(engine, "before_cursor_execute", record)
    assert [(row["name"], row["status"]) for row in rows] == [
        ("active", "CONFIGURED"), ("archived", "ARCHIVED")]
    # Metadata selectors are independent of projection readiness.
    assert len(statements) == 1
    assert "migration_projects" in statements[0]
    assert all("objects" not in statement for statement in statements)


def test_compact_source_selector_batches_related_reads():
    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    with sessionmaker(bind=engine)() as session:
        connection = AwsConnection(label="batched-source-list", secret_ocid="ocid1.vaultsecret.oc1..batched-source-list",
                                   aws_account_id="123456789012", default_region="us-east-1", control_bucket="control")
        session.add_all([
            Source(name=f"source-{index}", s3_bucket=f"bucket-{index}",
                   aws_region="us-east-1", destination_bucket="destination",
                   aws_connection=connection)
            for index in range(12)
        ])
        session.commit()
        statements = []
        def record(_connection, _cursor, statement, _parameters, _context, _executemany):
            statements.append(statement)
        event.listen(engine, "before_cursor_execute", record)
        try:
            rows = list_sources(session, compact=True)
        finally:
            event.remove(engine, "before_cursor_execute", record)
    assert len(rows) == 12
    assert len(statements) < 20


def test_source_selector_ad_hoc_lock_respects_active_pipeline_even_after_rediscovery():
    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    with sessionmaker(bind=engine)() as session:
        connection = AwsConnection(label="wave-creation-lock", secret_ocid="ocid1.vaultsecret.oc1..wave-lock",
                                   aws_account_id="123456789012", default_region="us-east-1", control_bucket="control")
        source = Source(name="wave-creation-lock", s3_bucket="source", aws_region="us-east-1",
                        destination_bucket="destination", discovery_generation=1)
        source.aws_connection = connection
        session.add(source)
        session.flush()
        run = DynamicPipelineRun(id=1901, source_id=source.id, status="NEEDS_ATTENTION",
                                 scheduled_restores=True, discovery_generation=1)
        session.add(run)
        session.commit()

        assert list_sources(session, compact=True)[0]["pipeline_wave_creation_locked"] is True
        run.status = "COMPLETED"
        session.commit()
        assert list_sources(session, compact=True)[0]["pipeline_wave_creation_locked"] is False
        run.status = "NEEDS_ATTENTION"
        source.discovery_generation = 2
        session.commit()
        assert list_sources(session, compact=True)[0]["pipeline_wave_creation_locked"] is True


def test_completed_empty_inventory_is_done_but_zero_byte_objects_remain_discovered():
    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    with sessionmaker(bind=engine)() as session:
        connection = AwsConnection(label="empty-inventory-connection", secret_ocid="ocid1.vaultsecret.oc1..empty-inventory",
                                   aws_account_id="123456789012", default_region="us-east-1", control_bucket="control")
        empty = Source(name="empty-inventory", s3_bucket="empty", aws_region="us-east-1", destination_bucket="destination",
                       status="DISCOVERED", discovery_completed_at=datetime.now(timezone.utc),
                       discovery_objects_inserted=0, discovery_size_bytes=None)
        zero_byte_file = Source(name="zero-byte-file", s3_bucket="zero-byte", aws_region="us-east-1", destination_bucket="destination",
                                status="DISCOVERED", discovery_completed_at=datetime.now(timezone.utc),
                                discovery_objects_inserted=1, discovery_size_bytes=0)
        empty.aws_connection = connection
        zero_byte_file.aws_connection = connection
        session.add_all([empty, zero_byte_file])
        session.commit()

        rows = {row["name"]: row for row in list_sources(session, compact=True)}

    assert rows["empty-inventory"]["migration_status"] == "COMPLETED"
    assert rows["empty-inventory"]["operational_status"] == "COMPLETED_EMPTY"
    assert rows["zero-byte-file"]["operational_status"] == "DISCOVERED"


def test_console_sse_change_hints_are_compact_and_fan_out_without_event_evidence():
    import asyncio
    from starlette.requests import Request
    import app.main as main

    payload = main.console_change_payload(
        kind="DISCOVERY_COMPLETED", source_id=18, wave_id=None, migration_project_id=7,
    )
    assert payload == {
        "kind": "DISCOVERY_COMPLETED", "source_id": 18, "wave_id": None,
        "migration_project_id": 7,
        "topics": ["discovery", "events", "operations", "sources"],
    }
    assert "message" not in payload and "object_key" not in payload
    frame = main.sse_frame("change", payload)
    assert frame.startswith("event: change\ndata: {") and frame.endswith("\n\n")

    broadcaster = main.ConsoleChangeBroadcaster()
    token, subscriber = broadcaster.subscribe()
    assert broadcaster.snapshot() == {"subscribers": 1, "overflow_resyncs": 0,
                                      "recent_deliveries": 0, "delivery_p95_seconds": 0.0}
    broadcaster.publish(payload)
    delivered, queued_at = subscriber.get_nowait()
    assert delivered == payload and queued_at <= main.time.monotonic()
    broadcaster.record_delivery(queued_at)
    assert broadcaster.snapshot()["recent_deliveries"] == 1
    assert broadcaster.snapshot()["delivery_p95_seconds"] >= 0
    broadcaster.unsubscribe(token)
    assert broadcaster.snapshot()["subscribers"] == 0

    token, subscriber = broadcaster.subscribe()
    for source_id in range(64):
        broadcaster.publish(main.console_change_payload(kind="TASK_UPDATED", source_id=source_id))
    broadcaster.publish(main.console_change_payload(kind="DISCOVERY_COMPLETED", source_id=999))
    overflow, _queued_at = subscriber.get_nowait()
    assert overflow == {
        "kind": "RESYNC", "source_id": None, "wave_id": None,
        "migration_project_id": None, "topics": main.CONSOLE_FULL_REFRESH_TOPICS,
    }
    assert subscriber.empty()
    assert broadcaster.snapshot()["subscribers"] == 1
    assert broadcaster.snapshot()["overflow_resyncs"] == 1
    broadcaster.unsubscribe(token)

    async def first_stream_frame():
        async def receive():
            return {"type": "http.request", "body": b"", "more_body": False}
        request = Request({"type": "http", "method": "GET", "path": "/api/stream/operations", "headers": []}, receive)
        request.state.console_principal = {"id": 1, "role": "VIEWER"}
        response = await main.stream_operational_changes(request)
        frame = await anext(response.body_iterator)
        await response.body_iterator.aclose()
        return response, frame

    response, frame = asyncio.run(first_stream_frame())
    assert response.media_type == "text/event-stream"
    assert response.headers["X-Accel-Buffering"] == "no"
    assert response.headers["Cache-Control"] == "no-cache, no-transform"
    assert 'event: ready' in frame and '"protocol":1' in frame


def test_direct_worker_sse_hints_infer_project_scope_without_exposing_progress():
    import app.main as main

    class Session:
        def __init__(self):
            self.sent = []

        def get_bind(self):
            return SimpleNamespace(dialect=SimpleNamespace(name="postgresql"))

        def scalar(self, _query):
            return 42

        def execute(self, _query, parameters):
            self.sent.append(json.loads(parameters["payload"]))

    session = Session()
    main.publish_console_change_hint(session, kind="TRANSFER_PROGRESS", source_id=7, wave_id=19)
    assert session.sent == [{
        "kind": "TRANSFER_PROGRESS", "source_id": 7, "wave_id": 19,
        "migration_project_id": 42,
        "topics": ["operations", "queue", "sources", "waves"],
    }]
    project_hint = main.console_change_payload(kind="TRANSFER_PROGRESS", migration_project_id=42)
    assert project_hint["topics"] == ["operations", "queue"]
    assert project_hint["source_id"] is None and project_hint["wave_id"] is None
    restore_hint = main.console_change_payload(kind="RESTORE_PROGRESS", migration_project_id=42)
    assert restore_hint["topics"] == ["operations", "queue"]


def test_diagnostic_par_is_encrypted_prefix_scoped_and_preflighted_without_leaking_url(monkeypatch):
    from app import main

    par = "https://objectstorage.sa-saopaulo-1.oraclecloud.com/p/token/n/namespace/b/diagnostics/o/"
    normalized = main.normalize_diagnostic_par_url(par)
    assert normalized == par
    encrypted = main.diagnostic_par_encrypt(normalized)
    assert "token" not in encrypted
    assert main.diagnostic_par_decrypt(encrypted) == normalized
    prefix = "HIAE/raijin-diagnostics/"
    assert main.diagnostic_par_object_url(normalized, prefix, "bundles/a file.zip").endswith("HIAE/raijin-diagnostics/bundles/a%20file.zip")

    calls = []
    class Response:
        def __init__(self, body=b'{}'): self.body = body
        def __enter__(self): return self
        def __exit__(self, *_): return False
        def getcode(self): return 200
        def read(self, _): return self.body
    def fake_urlopen(request, timeout):
        calls.append((request.get_method(), request.full_url, timeout))
        return Response(b'{"purpose":"diagnostic-par-preflight"}')
    monkeypatch.setattr(main, "urlopen", fake_urlopen)
    main.diagnostic_par_preflight(normalized, prefix)
    assert [method for method, _, _ in calls] == ["PUT", "GET"]
    assert all("token" in url for _, url, _ in calls)  # sent only to OCI, never returned by helpers


def test_diagnostic_par_force_replacement_requires_confirmation_and_clears_active_par(monkeypatch):
    from fastapi import HTTPException
    from app import main

    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    audits = []
    monkeypatch.setattr(main, "console_principal", lambda _request: {"id": 7})
    monkeypatch.setattr(main, "auth_audit", lambda _session, kind, **_kwargs: audits.append(kind))
    with sessionmaker(bind=engine)() as session:
        settings = main.runtime_settings(session)
        settings.diagnostic_par_encrypted = main.diagnostic_par_encrypt("https://example.invalid/p/token/n/ns/b/bucket/o/")
        settings.diagnostic_par_prefix = "diagnostics/"
        session.commit()
        with pytest.raises(HTTPException) as error:
            main.discard_diagnostic_bundle_par(object(), confirm=False, session=session)
        assert error.value.status_code == 409
        assert main.diagnostic_bundle_status(session)["configured"] is True
        assert main.discard_diagnostic_bundle_par(object(), confirm=True, session=session) == {"configured": False}
        session.expire_all()
        assert main.runtime_settings(session).diagnostic_par_encrypted is None
        assert main.runtime_settings(session).diagnostic_par_prefix is None
        assert audits == ["DIAGNOSTIC_PAR_DISCARDED"]


def test_diagnostic_queue_export_uses_current_queue_evidence_fields_and_tolerates_retired_fields():
    from app import main

    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    with sessionmaker(bind=engine)() as session:
        source = Source(name="diagnostic-queue", s3_bucket="source", aws_region="us-east-1", destination_bucket="destination")
        session.add(source); session.flush()
        wave = Wave(source_id=source.id, name="diagnostic-wave", max_bytes=1, restore_days=1, restore_tier="BULK")
        session.add(wave); session.flush()
        item = TransferQueueItem(source_id=source.id, wave_id=wave.id, object_id=1, size_bytes=10,
                                 state=TransferQueueState.FAILED, decision_reason="eligible after restore",
                                 priority_details_json=json.dumps({"last_transfer_error": {"message": "AWS denied", "aws": {"operation": "GetObject", "error_code": "AccessDenied"}}}))
        session.add(item); session.commit()

        item_id = item.id  # Evidence collection deliberately does not hydrate ORM instances.

        rows = main.diagnostic_rows(session, TransferQueueItem, ("id", "decision_reason", "entry_reason"))
        failures = main.diagnostic_transfer_failures(session)

    assert rows == [{"id": item_id, "decision_reason": "eligible after restore"}]
    assert failures[0]["last_transfer_error"]["aws"]["operation"] == "GetObject"


def test_diagnostic_bundle_captures_sanitized_postgres_and_host_pressure_evidence():
    from app import main

    engine = create_engine("sqlite+pysqlite:///:memory:")
    with sessionmaker(bind=engine)() as session:
        snapshot = main.postgres_diagnostic_snapshot(session)

    assert snapshot["dialect"] == "sqlite"
    assert snapshot["available"] is False
    assert "SQL text" in snapshot["redaction"]
    with main.API_TIMING_LOCK:
        previous_samples = list(main.API_TIMING_SAMPLES)
        main.API_TIMING_SAMPLES.clear()
        main.API_TIMING_SAMPLES.extend([
            {"at": "2026-01-01T00:00:00+00:00", "method": "GET", "path": "/api/sources/:id/waves", "status_code": 200, "elapsed_ms": 120.0},
            {"at": "2026-01-01T00:00:01+00:00", "method": "GET", "path": "/api/sources/:id/waves", "status_code": 200, "elapsed_ms": 420.0},
        ])
    try:
        latency = main.api_latency_snapshot()
        overview = main.api_latency_overview()
    finally:
        with main.API_TIMING_LOCK:
            main.API_TIMING_SAMPLES.clear()
            main.API_TIMING_SAMPLES.extend(previous_samples)
    assert latency["endpoints"][0]["path"] == "/api/sources/:id/waves"
    assert latency["endpoints"][0]["p95_ms"] == 420.0
    assert overview == {"requests": 2, "errors": 0, "p95_seconds": 0.42}
    assert "query strings" in latency["redaction"]
    source = Path("app/main.py").read_text(encoding="utf-8")
    assert '"host-status.json": capture.get("host-status.json", platform_status, database=False)' in source
    assert '"host-resource-history.json": capture.get("host-resource-history.json", platform_status_history, database=False)' in source
    assert '"postgres-diagnostics.json": capture.get("postgres-diagnostics.json", lambda: postgres_diagnostic_snapshot(session))' in source
    assert '"api-latency.json": capture.get("api-latency.json", api_latency_snapshot, database=False)' in source
    assert '"sources.json": capture.get("sources.json", lambda: list_sources(session, compact=True))' in source
    assert "pg_stat_database" in source
    assert "pg_stat_activity" in source
    assert "pg_locks" in source
    assert "pg_stat_statements" in source
    status_collector = Path("scripts/write-platform-status.sh").read_text(encoding="utf-8")
    assert "status-history.json" in status_collector
    assert "history[-120:]" in status_collector


def test_diagnostic_bundle_rejects_stale_or_partial_log_collection(monkeypatch):
    from app import main

    end = datetime.now(timezone.utc).replace(microsecond=0)
    payload = main.DiagnosticBundleRequest(start_at=end - timedelta(hours=1), end_at=end)
    complete = {
        "pending": False, "status": "SUCCEEDED", "available": True,
        "full_export": True, "truncated": False, "component": "all", "level": "all",
        "from": payload.start_at.isoformat(), "until": end.isoformat(),
        "collected_at": (end + timedelta(seconds=1)).isoformat(),
    }
    for changes in ({"component": "discovery"}, {"status": "FAILED"},
                    {"pending": True}, {"from": (end - timedelta(hours=6)).isoformat()},
                    {"collected_at": None}, {"available": False},
                    {"full_export": False}, {"truncated": True}):
        monkeypatch.setattr(main, "console_application_log_state", lambda **_kwargs: {**complete, **changes})
        with pytest.raises(HTTPException) as failure:
            main.upload_diagnostic_bundle(payload, None, None)
        assert failure.value.status_code == 409

    monkeypatch.setattr(main, "console_application_log_state", lambda **_kwargs: complete)
    monkeypatch.setattr(main, "runtime_settings", lambda _session: (_ for _ in ()).throw(RuntimeError("log validation passed")))
    with pytest.raises(RuntimeError, match="log validation passed"):
        main.upload_diagnostic_bundle(payload, None, None)

    assert "bundle.write(log_path, arcname=\"application-log.txt\")" in Path("app/main.py").read_text(encoding="utf-8")
    collector = Path("scripts/process-application-log-request.sh").read_text(encoding="utf-8")
    assert "tail -c 4194305" in collector
    assert 'if [[ "$full_export" == true ]]; then cat' in collector
    assert 'print(f"@{start.timestamp():.6f}")' in collector
    assert '--since "$journal_from" --until "$journal_until"' in collector
    assert '--since "$from" --until "$until" -u raijin-data-migration.service' not in collector
    assert "truncated=true" in collector
    assert '"collected_at"' in collector


def test_application_log_state_exposes_collection_time_and_supports_older_collectors(tmp_path, monkeypatch):
    from app import main

    result_file = tmp_path / "result.json"
    (tmp_path / "application.log").write_text("RAIJIN all all logs", encoding="utf-8")
    monkeypatch.setenv("RAIJIN_APPLICATION_LOG_RESULT_FILE", str(result_file))
    monkeypatch.setenv("RAIJIN_APPLICATION_LOG_REQUEST_FILE", str(tmp_path / "request.json"))
    finished = datetime.now(timezone.utc).isoformat()
    result = {"status": "SUCCEEDED", "from": "2026-11-30T00:00:00+00:00",
              "until": "2026-11-30T01:00:00+00:00", "component": "all", "level": "all",
              "collected_at": finished}
    result_file.write_text(json.dumps(result), encoding="utf-8")
    state = main.console_application_log_state(include_content=True)
    assert state["collected_at"] == finished
    assert state["content"] == "RAIJIN all all logs"

    result.pop("collected_at")
    result_file.write_text(json.dumps(result), encoding="utf-8")
    fallback = main.console_application_log_state()
    assert abs(datetime.fromisoformat(fallback["collected_at"]).timestamp() - result_file.stat().st_mtime) < 1

    (tmp_path / "bundle-result.json").write_text(json.dumps({**result, "full_export": True}), encoding="utf-8")
    (tmp_path / "bundle.log").write_text("complete bundle log", encoding="utf-8")
    bundle_state = main.console_application_log_state(bundle=True)
    assert bundle_state["full_export"] is True
    assert bundle_state["available"] is True
    assert "content" not in bundle_state


def test_diagnostic_bundle_preserves_complete_log_beyond_preview_limit(tmp_path, monkeypatch):
    import zipfile
    from app import main

    log_path = tmp_path / "bundle.log"
    log_bytes = b"A" * (5 * 1024 * 1024) + b"LAST LOG LINE\n"
    log_path.write_bytes(log_bytes)
    archive_path = tmp_path / "bundle.zip"
    monkeypatch.setattr(main, "runtime_settings", lambda _session: object())
    monkeypatch.setattr(main, "settings_dict", lambda _settings: {})
    monkeypatch.setattr(main, "platform_status", lambda: {})
    monkeypatch.setattr(main, "platform_status_history", lambda: {})
    monkeypatch.setattr(main, "postgres_diagnostic_snapshot", lambda _session: {})
    monkeypatch.setattr(main, "executive_diagnostic_snapshot", lambda _session: {
        'available':True,'sources':[{'source_id':17,'checkpoint_id':987,'last_progress_at':None}]})
    monkeypatch.setattr(main, "api_latency_snapshot", lambda: {})
    monkeypatch.setattr(main, "list_sources", lambda _session, compact: [])
    monkeypatch.setattr(main, "diagnostic_rows", lambda _session, _model, _fields, **_kw: [])
    monkeypatch.setattr(main, "diagnostic_transfer_failures", lambda _session, **_kw: [])
    name, metadata = main.build_diagnostic_bundle(
        None, app_logs={"status": "SUCCEEDED", "full_export": True},
        log_path=log_path, archive_path=archive_path)

    assert name.endswith(".zip")
    assert metadata["application_log_bytes"] == len(log_bytes)
    with zipfile.ZipFile(archive_path) as bundle:
        assert bundle.read("application-log.txt") == log_bytes
        manifest = json.loads(bundle.read("manifest.json"))
        assert manifest["application_log_bytes"] == len(log_bytes)
        assert "application_log_bytes" not in manifest["limits"]
        assert 'executive-preparation.json' in manifest['contains']
        checkpoints=json.loads(bundle.read('executive-preparation.json'))
        assert checkpoints['available'] and checkpoints['sources'][0]['checkpoint_id']==987


def test_diagnostic_bundle_streams_upload_and_removes_local_files(tmp_path, monkeypatch):
    from app import main

    end = datetime.now(timezone.utc).replace(microsecond=0)
    payload = main.DiagnosticBundleRequest(start_at=end - timedelta(hours=1), end_at=end)
    log_file = tmp_path / "bundle.log"
    log_file.write_bytes(b"complete collected log")
    monkeypatch.setenv("RAIJIN_APPLICATION_LOG_RESULT_FILE", str(tmp_path / "result.json"))
    monkeypatch.setattr(main, "console_application_log_state", lambda **_kwargs: {
        "pending": False, "status": "SUCCEEDED", "available": True, "full_export": True,
        "truncated": False, "component": "all", "level": "all",
        "from": payload.start_at.isoformat(), "until": end.isoformat(),
        "collected_at": (end + timedelta(seconds=1)).isoformat(),
    })
    monkeypatch.setattr(main, "runtime_settings", lambda _session: SimpleNamespace(
        diagnostic_par_encrypted="encrypted", diagnostic_par_prefix="diagnostics"))
    monkeypatch.setattr(main, "diagnostic_par_decrypt", lambda _encrypted: "https://objectstorage.example.com/p/token/n/ns/b/bucket/o/")
    monkeypatch.setattr(main, "diagnostic_par_preflight", lambda *_args: None)
    monkeypatch.setattr(main, "auth_audit", lambda *_args, **_kwargs: None)
    monkeypatch.setattr(main, "console_principal", lambda _request: {"id": 1})

    def fake_bundle(_session, *, app_logs, log_path, archive_path, client_context=None):
        assert log_path.read_bytes() == b"complete collected log"
        assert app_logs["full_export"] is True
        archive_path.write_bytes(b"streamed zip")
        return "bundles/diagnostic.zip", {"sha256": "digest", "size_bytes": 12, "application_log_bytes": 22}

    class Uploaded:
        def __enter__(self): return self
        def __exit__(self, *_args): return None
        def getcode(self): return 200

    def fake_urlopen(request, *, timeout):
        assert timeout == 90
        assert hasattr(request.data, "read")
        assert request.data.read() == b"streamed zip"
        return Uploaded()

    monkeypatch.setattr(main, "build_diagnostic_bundle", fake_bundle)
    monkeypatch.setattr(main, "urlopen", fake_urlopen)
    result = main.upload_diagnostic_bundle(payload, None, SimpleNamespace(commit=lambda: None))
    assert result["uploaded"] is True
    assert not log_file.exists()
    assert not list(tmp_path.glob("raijin-bundle-*"))

    log_file.write_bytes(b"complete collected log")
    monkeypatch.setattr(main, "urlopen", lambda *_args, **_kwargs: (_ for _ in ()).throw(main.URLError("offline")))
    with pytest.raises(HTTPException) as failure:
        main.upload_diagnostic_bundle(payload, None, SimpleNamespace(commit=lambda: None))
    assert failure.value.status_code == 502
    assert log_file.read_bytes() == b"complete collected log"
    assert not list(tmp_path.glob("raijin-bundle-*"))


def test_global_actionable_failure_banner_ignores_archived_sources():
    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine)
    with Session() as session:
        archived = Source(
            name="archived-failure", s3_bucket="source", aws_region="us-east-1",
            destination_bucket="destination", archived_at=datetime.now(timezone.utc),
        )
        active = Source(
            name="active-success", s3_bucket="source-2", aws_region="us-east-1",
            destination_bucket="destination",
        )
        session.add_all([archived, active])
        session.flush()
        archived_wave = Wave(
            source_id=archived.id, name="failed", max_bytes=1,
            restore_days=1, restore_tier="BULK", status="PAUSED",
        )
        active_wave = Wave(
            source_id=active.id, name="successful", max_bytes=1,
            restore_days=1, restore_tier="BULK", status="COMPLETED",
        )
        session.add_all([archived_wave, active_wave])
        session.flush()
        session.add_all([
            Task(wave_id=archived_wave.id, kind="TRANSFER_CONTINUOUS", state=TaskState.FAILED),
            Task(wave_id=active_wave.id, kind="TRANSFER_CONTINUOUS", state=TaskState.SUCCEEDED),
        ])
        session.commit()
        assert operations_overview(session)["tasks"]["ACTIONABLE_FAILED"] == 0


def test_operations_overview_reports_raiju_and_raikou_occupancy():
    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine)
    with Session() as session:
        source = Source(name="worker-status", s3_bucket="source", aws_region="us-east-1", destination_bucket="destination")
        session.add(source)
        session.flush()
        wave = Wave(
            source_id=source.id, name="wave-001", max_bytes=1024,
            restore_days=1, restore_tier="BULK", status="TRANSFERRING",
            active_transfer_workers=5,
        )
        session.add(wave)
        session.flush()
        in_flight = ObjectRecord(source_id=source.id, wave_id=wave.id, object_key="in-flight.bin", size_bytes=1024, state=ObjectState.TRANSFERRING)
        session.add(in_flight)
        session.flush()
        session.add_all([
            TransferQueueItem(source_id=source.id, wave_id=wave.id, object_id=in_flight.id, size_bytes=1024, state=TransferQueueState.LEASED),
            Task(wave_id=wave.id, kind="TRANSFER_CONTINUOUS", state=TaskState.RUNNING),
            Task(wave_id=wave.id, kind="POLL_RESTORE", state=TaskState.RUNNING),
        ])
        session.commit()

        workers = operations_overview(session)["workers"]

        assert workers["raiju"] == {"active": 1, "busy": 1, "idle": 0}
        assert workers["raikou"] == {
            "busy": 1,
            "roles": {
                "restore": {"busy": 1},
                "discovery": {"busy": 0},
                "audit": {"busy": 0},
            },
        }


def test_active_operations_shows_durable_work_and_respects_project_scope():
    import app.main as main

    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine)
    with Session() as session:
        first_project = main.MigrationProject(name="active-ops-first")
        second_project = main.MigrationProject(name="active-ops-second")
        session.add_all([first_project, second_project])
        session.flush()
        first = Source(name="active-ops-source", s3_bucket="first-bucket", aws_region="us-east-1",
                       destination_bucket="destination", migration_project_id=first_project.id)
        second = Source(name="other-ops-source", s3_bucket="second-bucket", aws_region="us-east-1",
                        destination_bucket="destination", migration_project_id=second_project.id)
        session.add_all([first, second])
        session.flush()
        wave = Wave(source_id=first.id, name="active-ops-wave", max_bytes=1024,
                    restore_days=1, restore_tier="BULK", status="RESTORING")
        session.add(wave)
        session.flush()
        session.add_all([
            Task(wave_id=wave.id, kind="POLL_RESTORE", state=TaskState.RUNNING),
            DiscoveryJob(source_id=first.id, mode="INTELLIGENT_TIERING_ARCHIVE_PROBE",
                         state=TaskState.RUNNING, checkpoint_objects_observed=5,
                         checkpoint_target_objects=12),
            DiscoveryJob(source_id=second.id, mode="REMOTE_LIST", state=TaskState.RUNNING),
        ])
        session.flush()
        session.add(main.Event(source_id=first.id, wave_id=wave.id,
                               kind="RESTORE_POLL", message="Still restoring"))
        session.commit()

        result = main.active_operations(session=session, project_id=first_project.id)
        assert result["shown"] == 2
        assert {item["source_id"] for item in result["items"]} == {first.id}
        probe = next(item for item in result["items"] if item["kind"] == "DISCOVERY")
        assert probe["owner"] == "Raikō::Kō"
        assert (probe["progress_current"], probe["progress_total"]) == (5, 12)
        restore = next(item for item in result["items"] if item["kind"] == "TASK")
        assert restore["task_kind"] == "POLL_RESTORE"
        assert restore["owner"] == "Raikō::Sei"
        assert restore["wave_id"] == wave.id
        assert restore["last_event_kind"] == "RESTORE_POLL"
        detail = main.task_details(task_id=restore["id"], session=session)
        assert detail["wave_id"] == wave.id
        assert detail["source_id"] == first.id
        assert detail["state"] == TaskState.RUNNING
        assert main.active_operations(session=session, project_id=second_project.id)["shown"] == 1
        from datetime import timedelta
        wave.planner_mode, wave.status = 'P0_IMPORT', 'TRANSFER_DRAINING'
        now = main.utcnow()
        transfer = Task(wave_id=wave.id, kind='TRANSFER_CONTINUOUS',
                        created_at=now-timedelta(minutes=10), available_at=now)
        session.add(transfer)
        session.commit()
        def current():
            return next(row for row in main.active_operations(session=session, project_id=first_project.id)['items']
                        if row.get('task_kind') == 'TRANSFER_CONTINUOUS')
        assert current()['transfer_state'] == 'WAITING_SLOT'
        assert current()['execution_seconds'] is None
        transfer.available_at = now + timedelta(minutes=1)
        session.commit()
        assert current()['transfer_state'] == 'REVALIDATING'
        transfer.state, transfer.attempts = TaskState.RUNNING, 1
        session.add(main.Event(wave_id=wave.id, kind='TASK_CLAIMED',
                    message=f'Task {transfer.id} sharing free Raiju slots with task 1',
                    created_at=now-timedelta(seconds=15)))
        session.commit()
        row = current()
        assert row['queue_seconds'] == 585 and 15 <= row['execution_seconds'] < 30
        assert row['transfer_state'] == 'WAITING_SLOT'


def test_active_sources_cannot_silently_share_an_s3_prefix_scope():
    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine)
    with Session() as session:
        parent = Source(name="parent", s3_bucket="shared", aws_region="us-east-1", destination_bucket="destination")
        child = Source(name="child", s3_bucket="shared", aws_region="us-east-1", destination_bucket="destination")
        archived = Source(name="archived", s3_bucket="shared", aws_region="us-east-1", destination_bucket="destination", archived_at=datetime.now(timezone.utc))
        session.add_all([parent, child, archived]); session.flush()
        session.add_all([
            SourcePrefix(id=20, source_id=parent.id, prefix="app/"),
            SourcePrefix(id=21, source_id=child.id, prefix="other/"),
            SourcePrefix(id=22, source_id=archived.id, prefix="app/images/"),
        ])
        session.flush()
        conflicts = active_source_scope_conflicts(session, "shared", ["app/images/archives/"], child.id)
        assert [(item["source_name"], item["existing_prefix"]) for item in conflicts] == [("parent", "app/")]
        assert not active_source_scope_conflicts(session, "shared", ["unrelated/"], child.id)


def test_transfer_release_policy_is_captured_by_a_wave_not_the_source():
    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine)
    with Session() as session:
        source = Source(name="strategy-lock", s3_bucket="source", aws_region="us-east-1", destination_bucket="destination")
        session.add(source); session.flush()
        wave = Wave(id=1, source_id=source.id, name="draft", max_bytes=1, restore_days=1, restore_tier="BULK", status="PLANNED")
        session.add(wave); session.flush()
        assert wave.transfer_release_policy == "AS_OBJECTS_AVAILABLE"


def test_raikou_roles_and_raiju_claim_disjoint_durable_responsibilities():
    assert RAIKOU_RESTORE_TASK_KINDS == {"SUBMIT_BATCH_RESTORE", "PREPARE_STANDARD", "POLL_RESTORE"}
    assert RAIKOU_AUDIT_TASK_KINDS == {"VERIFY_WAVE"}
    assert RAIKOU_TASK_KINDS == RAIKOU_RESTORE_TASK_KINDS | RAIKOU_AUDIT_TASK_KINDS
    assert TRANSFER_TASK_KINDS == {"TRANSFER_CONTINUOUS"}
    assert RAIKOU_TASK_KINDS.isdisjoint(TRANSFER_TASK_KINDS)
    assert task_kinds_for_role("raikou-shin") == frozenset()
    assert task_kinds_for_role("raikou-sei") == RAIKOU_RESTORE_TASK_KINDS
    assert task_kinds_for_role("raikou-ko") == frozenset()
    assert task_kinds_for_role("raikou-kai") == RAIKOU_AUDIT_TASK_KINDS
    assert task_kinds_for_role("transfer") == TRANSFER_TASK_KINDS
    assert task_kinds_for_role("raiju") == TRANSFER_TASK_KINDS
    assert task_kinds_for_role("all") is None
    with pytest.raises(RuntimeError, match="raikou-shin"):
        task_kinds_for_role("raikou")
    with pytest.raises(RuntimeError, match="raikou-shin"):
        task_kinds_for_role("governance")
    worker = Path("app/real_worker.py").read_text(encoding="utf-8")
    assert "def ensure_transfer_task" in worker
    assert "TransferQueueItem" in worker
    assert "claim_continuous_transfer_batch" in worker


def test_continuous_lane_dispatch_batches_and_cooperative_preemption_are_durable():
    """The next free Raiju must re-evaluate durable priority without stopping I/O."""
    queue_columns = TransferQueueItem.__table__.columns
    batch_columns = TransferDispatchBatch.__table__.columns
    segment_columns = TransferLaneSegment.__table__.columns
    assert {
        "dispatch_batch_id", "preemption_cooldown_until",
        "preemption_successor_item_id", "preemption_requested_at",
    } <= set(queue_columns.keys())
    assert {
        "source_id", "wave_id", "task_id", "priority_band", "priority_score",
        "object_limit", "byte_limit", "object_count", "bytes_planned",
        "worker_target", "reason", "preempted_batch_id", "started_at", "completed_at",
    } <= set(batch_columns.keys())
    assert {"queue_item_id", "worker_slot", "entry_reason", "exit_reason", "nearest_expiry_at"} <= set(segment_columns.keys())
    worker = Path("app/real_worker.py").read_text(encoding="utf-8")
    assert "return_when=FIRST_COMPLETED" in worker
    assert "max_items=len(remaining_slots)" in worker
    assert "settle_ready_before_refill" in worker
    assert "choose_cooperative_preemption_target" in worker
    assert "preemption_cooldown_until" in worker
    assert "CONTINUOUS_TRANSFER_COOPERATIVE_PREEMPTION_RESERVED" in worker
    assert "CONTINUOUS_TRANSFER_COOPERATIVE_PREEMPTION_EXECUTED" in worker
    assert "never an admission threshold" in worker


def test_continuous_lane_counts_the_initial_lease_for_single_object_admission():
    """A just-claimed sole item must still start at least one Raiju."""
    worker = Path("app/real_worker.py").read_text(encoding="utf-8")
    assert "live_leases + len(initial) + global_ready_after_initial_claim" in worker


def test_completed_object_lease_is_reconciled_after_raiju_interruption():
    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine)
    with Session() as session:
        source = Source(name="reconcile-lane", s3_bucket="source", aws_region="us-east-1", destination_bucket="destination")
        session.add(source); session.flush()
        wave = Wave(source_id=source.id, name="wave", max_bytes=1024, restore_days=1, restore_tier="BULK", status="TRANSFERRING")
        session.add(wave); session.flush()
        obj = ObjectRecord(source_id=source.id, wave_id=wave.id, object_key="done", size_bytes=1024,
                           state=ObjectState.TRANSFERRED,
                           transferred_at=datetime.now(timezone.utc) - timedelta(
                               seconds=CONTINUOUS_SETTLEMENT_GRACE_SECONDS + 1
                           ))
        session.add(obj); session.flush()
        batch = TransferDispatchBatch(source_id=source.id, wave_id=wave.id, state="CLAIMED")
        session.add(batch); session.flush()
        item = TransferQueueItem(source_id=source.id, wave_id=wave.id, object_id=obj.id, size_bytes=1024,
                                 state=TransferQueueState.LEASED, lease_owner="interrupted-raiju",
                                 dispatch_batch_id=batch.id)
        session.add(item); session.flush()
        segment = TransferLaneSegment(source_id=source.id, wave_id=wave.id,
                                      queue_item_id=item.id, started_at=datetime.now(timezone.utc))
        session.add(segment); session.commit()

        assert reconcile_completed_continuous_item_leases(session, source) == 1
        session.commit()
        recovered = session.get(TransferQueueItem, item.id)
        assert recovered.state == TransferQueueState.TRANSFERRED
        assert recovered.lease_owner is None
        assert session.get(TransferLaneSegment, segment.id).completed_at is not None
        assert session.get(TransferLaneSegment, segment.id).bytes_transferred == obj.size_bytes
        assert session.get(TransferDispatchBatch, batch.id).state == "COMPLETED"


def test_recent_completed_object_keeps_its_lease_during_normal_settlement():
    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine)
    with Session() as session:
        source = Source(name="settlement-grace", s3_bucket="source", aws_region="us-east-1",
                        destination_bucket="destination")
        session.add(source); session.flush()
        wave = Wave(source_id=source.id, name="wave", max_bytes=1, restore_days=1,
                    restore_tier="BULK", status="TRANSFERRING")
        session.add(wave); session.flush()
        obj = ObjectRecord(source_id=source.id, wave_id=wave.id, object_key="recent", size_bytes=1,
                           state=ObjectState.TRANSFERRED, transferred_at=datetime.now(timezone.utc))
        session.add(obj); session.flush()
        item = TransferQueueItem(source_id=source.id, wave_id=wave.id, object_id=obj.id,
                                 size_bytes=1, state=TransferQueueState.LEASED,
                                 lease_owner="active-raiju")
        session.add(item); session.commit()
        assert reconcile_completed_continuous_item_leases(session, source) == 0
        assert session.get(TransferQueueItem, item.id).state == TransferQueueState.LEASED


def test_critical_bandwidth_plan_prioritizes_expiry_without_exceeding_lane():
    plan = ContinuousBandwidthPlan(1100 * 125000, critical_priority=90)
    for object_id in range(1, 6):
        plan.register(object_id, 100 if object_id == 1 else 60)
    rates = [plan.rate_for(object_id) for object_id in range(1, 6)]
    assert rates[0] > rates[1] * 100
    assert sum(rates) <= 1100 * 125000
    plan.update(2, 95)
    rates = [plan.rate_for(object_id) for object_id in range(1, 6)]
    assert rates[0] == rates[1]
    assert sum(rates) <= 1100 * 125000
    plan.unregister(1)
    plan.unregister(2)
    ordinary = [plan.rate_for(object_id) for object_id in range(3, 6)]
    assert len(set(ordinary)) == 1


def test_critical_concurrency_starts_small_and_expands_only_after_stable_underuse():
    controller = CriticalConcurrencyController(initial_workers=8, link_mbps=1100)
    assert controller.desired_workers(25, critical=True, active_workers=25, observed_mbps=1100)[0] == 8
    assert controller.desired_workers(25, critical=True, active_workers=8, observed_mbps=800)[0] == 8
    assert controller.desired_workers(25, critical=True, active_workers=8, observed_mbps=800)[0] == 8
    target, reason = controller.desired_workers(25, critical=True, active_workers=8, observed_mbps=800)
    assert target == 9
    assert "increased" in reason


def test_critical_concurrency_holds_productive_slots_regardless_of_high_utilization():
    controller = CriticalConcurrencyController(initial_workers=8, link_mbps=1100)
    controller.target = 10
    for _ in range(3):
        assert controller.desired_workers(25, critical=True, active_workers=10, observed_mbps=1100)[0] == 10
    assert controller.desired_workers(25, critical=False, active_workers=10, observed_mbps=1100)[0] == 25


def test_critical_concurrency_only_contracts_with_the_normal_backlog_ceiling():
    controller = CriticalConcurrencyController(initial_workers=8, link_mbps=1100)
    controller.target = 50
    for _ in range(4):
        assert controller.desired_workers(60, critical=True, active_workers=50, observed_mbps=1100)[0] == 50
    assert controller.desired_workers(12, critical=True, active_workers=50, observed_mbps=1100)[0] == 12


def test_normal_lane_concurrency_uses_aggregate_rate_and_holds_productive_slots():
    from app.real_worker import LaneConcurrencyController, LANE_CONCURRENCY_STABLE_SAMPLES

    controller = LaneConcurrencyController(initial_workers=12, minimum_workers=5, link_mbps=1100)
    # Full utilization is evidence that every slot is useful; no scale-down
    # experiment occurs merely because the lane is above the target floor.
    for _ in range(LANE_CONCURRENCY_STABLE_SAMPLES):
        target, reason = controller.desired_workers(50, active_workers=12, observed_mbps=1080)
        assert target == 12 and reason is None
    # Prove it adds capacity only after sustained aggregate
    # underutilization—not from an individual file rate.
    for _ in range(LANE_CONCURRENCY_STABLE_SAMPLES - 1):
        assert controller.desired_workers(50, active_workers=12, observed_mbps=950)[0] == 12
    target, reason = controller.desired_workers(50, active_workers=12, observed_mbps=950)
    assert target == 13
    assert "experiment started" in reason


def test_normal_lane_concurrency_contracts_only_when_the_eligible_backlog_is_smaller():
    from app.real_worker import LaneConcurrencyController

    controller = LaneConcurrencyController(initial_workers=12, minimum_workers=5, link_mbps=1100)
    target, reason = controller.desired_workers(3, active_workers=12, observed_mbps=1100)
    assert target == 3
    assert reason is None


def test_normal_lane_concurrency_holds_steady_at_or_above_90_percent():
    from app.real_worker import LaneConcurrencyController

    controller = LaneConcurrencyController(initial_workers=8, minimum_workers=5, link_mbps=1100)
    for observed_mbps in [990, 1000, 1056, 1100] * 3:
        assert controller.desired_workers(50, active_workers=8, observed_mbps=observed_mbps)[0] == 8


def test_normal_lane_stops_expanding_when_the_last_raiju_has_no_marginal_gain():
    from app.real_worker import (
        LaneConcurrencyController,
        LANE_CONCURRENCY_STABLE_SAMPLES,
        LANE_EXPERIMENT_VALIDATION_SAMPLES,
    )

    controller = LaneConcurrencyController(
        initial_workers=8, minimum_workers=5, link_mbps=1100,
        minimum_marginal_gain_mbps=15,
    )
    now = datetime(2026, 9, 17, tzinfo=timezone.utc)
    for offset in range(LANE_CONCURRENCY_STABLE_SAMPLES):
        target, _reason = controller.desired_workers(
            50, active_workers=8, observed_mbps=950, now=now + timedelta(seconds=20 * offset)
        )
    assert target == 9
    # Let the candidate settle, then prove a 4 Mbps gain is rejected. A
    # later throughput loss must not reopen the same runaway experiment.
    for offset in range(LANE_EXPERIMENT_VALIDATION_SAMPLES):
        target, reason = controller.desired_workers(
            50, active_workers=9, observed_mbps=954,
            now=now + timedelta(
                seconds=20 * (LANE_CONCURRENCY_STABLE_SAMPLES - 1) + 60 + 20 * offset
            ),
        )
    assert target == 8
    assert "marginal gain" in (reason or "")
    assert controller.last_marginal_gain_mbps == 4
    for offset in range(3):
        target, _reason = controller.desired_workers(
            50, active_workers=8, observed_mbps=850,
            now=now + timedelta(minutes=5, seconds=20 * offset),
        )
    assert target == 8


def test_underfilled_lane_discards_a_rejected_cohort_before_next_growth_decision():
    from app.real_worker import (
        LaneConcurrencyController,
        LANE_CONCURRENCY_STABLE_SAMPLES,
        LANE_EXPERIMENT_VALIDATION_SAMPLES,
    )

    controller = LaneConcurrencyController(
        initial_workers=5, minimum_workers=5, link_mbps=1100,
        minimum_marginal_gain_mbps=15,
    )
    now = datetime(2026, 9, 30, tzinfo=timezone.utc)
    for offset in range(LANE_CONCURRENCY_STABLE_SAMPLES):
        controller.desired_workers(50, active_workers=5, observed_mbps=850,
                                   now=now + timedelta(seconds=20 * offset))
    assert controller.target == 6
    for offset in range(LANE_EXPERIMENT_VALIDATION_SAMPLES):
        controller.desired_workers(50, active_workers=6, observed_mbps=854,
                                   now=now + timedelta(seconds=300 + 20 * offset))
    assert controller._growth_blocked
    for offset in range(LANE_CONCURRENCY_STABLE_SAMPLES):
        target, reason = controller.desired_workers(
            50, active_workers=1, observed_mbps=380,
            now=now + timedelta(minutes=20, seconds=offset * 20),
        )
        if offset < LANE_CONCURRENCY_STABLE_SAMPLES - 1:
            assert controller._growth_blocked
    assert target == 5
    assert not controller._growth_blocked
    assert "underfilled" in (reason or "")


def test_brief_refill_and_stale_heartbeats_preserve_rejection():
    controller = real_worker.LaneConcurrencyController(8, 5, 1100)
    controller._growth_blocked = True
    until = datetime.now(timezone.utc) + timedelta(hours=6)
    controller._cooldown_until = until
    for active, fresh in [(7, True), (7, True)] + [(7, False)] * 20 + [(8, True), (7, True)]:
        assert controller.desired_workers(50, active_workers=active, observed_mbps=400,
                                          sample_is_new=fresh)[0] == 8
        assert controller._growth_blocked and controller._cooldown_until == until
    assert controller.desired_workers(50, active_workers=7, observed_mbps=400,
                                      effective_cap=5, sample_is_new=False)[0] == 5


def test_normal_lane_uses_a_proven_operational_ceiling_without_lowering_the_contract():
    from app.real_worker import LaneConcurrencyController, LANE_CONCURRENCY_STABLE_SAMPLES

    controller = LaneConcurrencyController(
        initial_workers=8, minimum_workers=5, link_mbps=1100,
    )
    # 1,020 Mbps is above 90% of both configured and well-sampled operational
    # ceilings. The efficient cohort
    # must be held instead of adding workers that history says add no value.
    for _ in range(LANE_CONCURRENCY_STABLE_SAMPLES + 2):
        target, reason = controller.desired_workers(
            50, active_workers=8, observed_mbps=1020,
            operational_ceiling_mbps=1062,
        )
        assert target == 8 and reason is None
    assert controller.decision_ceiling_mbps == 1062


def test_autoscale_noise_is_measured_within_each_cohort():
    from app.real_worker import (
        LaneConcurrencyController,
        LANE_CONCURRENCY_STABLE_SAMPLES,
        LANE_EXPERIMENT_VALIDATION_SAMPLES,
    )

    controller = LaneConcurrencyController(
        initial_workers=8, minimum_workers=5, link_mbps=1100,
        minimum_marginal_gain_mbps=5,
    )
    now = datetime(2026, 9, 24, tzinfo=timezone.utc)
    for index in range(LANE_CONCURRENCY_STABLE_SAMPLES):
        controller.desired_workers(
            50, active_workers=8, observed_mbps=950 + index % 2,
            now=now + timedelta(seconds=20 * index),
        )
    assert controller.target == 9
    reason = None
    for index in range(LANE_EXPERIMENT_VALIDATION_SAMPLES):
        _, reason = controller.desired_workers(
            50, active_workers=9, observed_mbps=1000 + index % 2,
            now=now + timedelta(
                seconds=20 * (LANE_CONCURRENCY_STABLE_SAMPLES - 1) + 60 + 20 * index
            ),
        )
    assert controller.approved_target == 9
    assert "accepted" in (reason or "")


def test_normal_lane_allows_one_controlled_reprobe_after_a_long_block():
    from app.real_worker import (
        LaneConcurrencyController,
        LANE_CONCURRENCY_STABLE_SAMPLES,
        LANE_EXPERIMENT_VALIDATION_SAMPLES,
        LANE_GROWTH_REPROBE_SECONDS,
    )

    controller = LaneConcurrencyController(
        initial_workers=8, minimum_workers=5, link_mbps=1100,
        minimum_marginal_gain_mbps=15,
    )
    now = datetime(2026, 9, 17, tzinfo=timezone.utc)
    for offset in range(LANE_CONCURRENCY_STABLE_SAMPLES):
        controller.desired_workers(
            50, active_workers=8, observed_mbps=950,
            now=now + timedelta(seconds=20 * offset),
        )
    experiment_base = 20 * (LANE_CONCURRENCY_STABLE_SAMPLES - 1) + 60
    for offset in range(LANE_EXPERIMENT_VALIDATION_SAMPLES):
        target, _ = controller.desired_workers(
            50, active_workers=9, observed_mbps=954,
            now=now + timedelta(seconds=experiment_base + 20 * offset),
        )
    assert target == 8
    rejected_at = now + timedelta(
        seconds=experiment_base + 20 * (LANE_EXPERIMENT_VALIDATION_SAMPLES - 1)
    )
    before = rejected_at + timedelta(seconds=LANE_GROWTH_REPROBE_SECONDS - 1)
    assert controller.desired_workers(50, active_workers=8, observed_mbps=900, now=before)[0] == 8
    after = rejected_at + timedelta(seconds=LANE_GROWTH_REPROBE_SECONDS)
    # The old windows are discarded at the cooldown boundary. Re-probing is
    # possible only after a complete fresh, consecutive baseline.
    for offset in range(LANE_CONCURRENCY_STABLE_SAMPLES):
        target, reason = controller.desired_workers(
            50, active_workers=8, observed_mbps=900 + offset % 2,
            now=after + timedelta(seconds=20 * offset),
        )
        if offset < LANE_CONCURRENCY_STABLE_SAMPLES - 1:
            assert target == 8
    assert target == 9
    assert "experiment started" in (reason or "")


def test_normal_lane_enforces_effective_host_cap_before_admission():
    from app.real_worker import LaneConcurrencyController

    controller = LaneConcurrencyController(initial_workers=12, minimum_workers=5, link_mbps=1100)
    target, _reason = controller.desired_workers(
        100, active_workers=12, observed_mbps=900, effective_cap=8,
    )
    assert target == 8


def test_rejected_growth_restart_migrates_a_legacy_permanent_block_to_timed_reprobe():
    from app.main import TransferAutoscaleState
    from app.real_worker import LaneConcurrencyController, LANE_CONCURRENCY_STABLE_SAMPLES

    anchor = datetime(2026, 9, 17, tzinfo=timezone.utc)
    state = TransferAutoscaleState(
        source_id=1, approved_workers=8, target_workers=8,
        growth_blocked=True, marginal_gain_mbps=-300, updated_at=anchor,
    )
    controller = real_worker.LaneConcurrencyController(
        initial_workers=5, minimum_workers=5, link_mbps=1100,
    )
    controller.restore(state)
    for offset in range(5):
        target, _reason = controller.desired_workers(
            100, active_workers=8, observed_mbps=500, effective_cap=16,
            now=anchor + timedelta(hours=5, seconds=offset * 20),
        )
    assert target == 8
    for offset in range(LANE_CONCURRENCY_STABLE_SAMPLES):
        target, _reason = controller.desired_workers(
            100, active_workers=8, observed_mbps=500, effective_cap=16,
            now=anchor + timedelta(hours=6, seconds=20 * offset),
        )
        if offset < LANE_CONCURRENCY_STABLE_SAMPLES - 1:
            assert target == 8
    assert target == 9


def test_underfilled_recovery_does_not_retain_a_rejected_growth_cooldown():
    from app.main import TransferAutoscaleState
    from app.real_worker import LaneConcurrencyController

    anchor = datetime(2026, 9, 30, tzinfo=timezone.utc)
    state = TransferAutoscaleState(
        source_id=1, approved_workers=5, target_workers=5,
        growth_blocked=False, marginal_gain_mbps=-14.89,
        cooldown_until=anchor + timedelta(hours=6), updated_at=anchor,
    )
    controller = LaneConcurrencyController(initial_workers=5, minimum_workers=5, link_mbps=1100)
    controller.restore(state)
    assert controller._cooldown_until is None


def test_completed_small_objects_contribute_once_to_an_independent_window():
    from app.main import TransferAutoscaleState

    engine = create_engine('sqlite+pysqlite:///:memory:')
    Base.metadata.create_all(engine)
    now = datetime(2026, 9, 17, tzinfo=timezone.utc)
    with sessionmaker(bind=engine)() as session:
        source = Source(name='completed-window', s3_bucket='source', aws_region='us-east-1', destination_bucket='destination')
        session.add(source); session.flush()
        state = TransferAutoscaleState(source_id=source.id, sample_at=now,
                                      sample_progress_json=json.dumps({'123': 2_000_000}))
        session.add(state); session.flush()
        prior = real_worker._completed_bytes_in_sample(state, 123, 5_000_000, now - timedelta(seconds=5))
        new = real_worker._completed_bytes_in_sample(state, 124, 7_000_000, now + timedelta(seconds=1))
        assert (prior, new) == (3_000_000, 7_000_000)
        assert real_worker._completed_bytes_in_sample(state, 125, 7_000_000, now - timedelta(seconds=1)) == 0
        tiny = sum(real_worker._completed_bytes_in_sample(state, 1000 + index, 1_000,
                   now + timedelta(seconds=1)) for index in range(1_000))
        rate, fresh = real_worker._continuous_aggregate_rate_sample(
            session, state, [], now=now + timedelta(seconds=20), completed_bytes=prior + new + tiny)
        assert fresh and rate == 4.4
        assert real_worker._continuous_aggregate_rate_sample(
            session, state, [], now=now + timedelta(seconds=25)) == (4.4, False)


def test_aggregate_lane_rate_uses_progress_delta_once_per_window():
    """A repeated checkpoint must not become several autoscale samples."""
    from app.main import TransferAutoscaleState

    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine)
    now = datetime(2026, 9, 17, tzinfo=timezone.utc)
    with Session() as session:
        source = Source(name="rate-window", s3_bucket="source", aws_region="us-east-1", destination_bucket="destination")
        session.add(source); session.flush()
        wave = Wave(source_id=source.id, name="wave", max_bytes=100_000_000, restore_days=1, restore_tier="BULK", status="TRANSFER_DRAINING")
        session.add(wave); session.flush()
        obj = ObjectRecord(source_id=source.id, wave_id=wave.id, object_key="active.bin", size_bytes=100_000_000,
                           state=ObjectState.TRANSFERRING, transfer_progress_bytes=10_000_000, transfer_progress_at=now)
        session.add(obj); session.flush()
        item = TransferQueueItem(source_id=source.id, wave_id=wave.id, object_id=obj.id, size_bytes=obj.size_bytes,
                                 state=TransferQueueState.LEASED)
        state = TransferAutoscaleState(source_id=source.id)
        session.add_all([item, state]); session.commit()

        rate, fresh = real_worker._continuous_aggregate_rate_sample(session, state, [item.id], now=now)
        assert (rate, fresh) == (0.0, False)
        obj.transfer_progress_bytes += 50_000_000
        obj.transfer_progress_at = now + timedelta(seconds=20)
        rate, fresh = real_worker._continuous_aggregate_rate_sample(session, state, [item.id], now=now + timedelta(seconds=20))
        assert fresh is True and rate == 20.0
        measurement = session.scalar(select(TransferLaneMeasurement).where(
            TransferLaneMeasurement.source_id == source.id
        ))
        assert measurement is not None
        assert measurement.aggregate_mbps == 20.0
        repeated_rate, repeated_fresh = real_worker._continuous_aggregate_rate_sample(session, state, [item.id], now=now + timedelta(seconds=25))
        assert repeated_rate == 20.0 and repeated_fresh is False


def test_aggregate_lane_rate_accepts_sqlite_reloaded_naive_timestamp():
    """separado Local must not fail after SQLite removes the stored UTC offset."""
    from app.main import TransferAutoscaleState

    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine)
    now = datetime(2026, 9, 17, tzinfo=timezone.utc)
    with Session() as session:
        source = Source(name="sqlite-rate-window", s3_bucket="source", aws_region="us-east-1", destination_bucket="destination")
        session.add(source); session.flush()
        wave = Wave(source_id=source.id, name="wave", max_bytes=100_000_000, restore_days=1,
                    restore_tier="BULK", status="TRANSFER_DRAINING")
        session.add(wave); session.flush()
        obj = ObjectRecord(source_id=source.id, wave_id=wave.id, object_key="active.bin", size_bytes=100_000_000,
                           state=ObjectState.TRANSFERRING, transfer_progress_bytes=60_000_000,
                           transfer_progress_at=now)
        session.add(obj); session.flush()
        item = TransferQueueItem(source_id=source.id, wave_id=wave.id, object_id=obj.id, size_bytes=obj.size_bytes,
                                 state=TransferQueueState.LEASED)
        state = TransferAutoscaleState(
            source_id=source.id,
            # This is the exact shape SQLite returns after a committed reload.
            sample_at=(now - timedelta(seconds=20)).replace(tzinfo=None),
            sample_progress_json=json.dumps({str(obj.id): 10_000_000}),
        )
        session.add_all([item, state]); session.flush()
        state.sample_progress_json = json.dumps({str(obj.id): 10_000_000})

        rate, fresh = real_worker._continuous_aggregate_rate_sample(
            session, state, [item.id], now=now,
        )
        assert fresh is True and rate == 20.0


def test_aggregate_lane_rate_rolls_baseline_without_fabricating_no_progress():
    from app.main import TransferAutoscaleState

    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine)
    now = datetime(2026, 9, 22, tzinfo=timezone.utc)
    with Session() as session:
        source = Source(name="no-progress", s3_bucket="source", aws_region="us-east-1",
                        destination_bucket="destination")
        wave = Wave(source=source, name="wave", max_bytes=1, restore_days=1,
                    restore_tier="BULK", status="TRANSFER_DRAINING")
        session.add_all([source, wave]); session.flush()
        obj = ObjectRecord(source_id=source.id, wave_id=wave.id, object_key="still.bin",
                           size_bytes=100, state=ObjectState.TRANSFERRING,
                           transfer_progress_bytes=50, transfer_progress_at=now)
        session.add(obj); session.flush()
        item = TransferQueueItem(source_id=source.id, wave_id=wave.id, object_id=obj.id,
                                 size_bytes=100, state=TransferQueueState.LEASED)
        state = TransferAutoscaleState(source_id=source.id, observed_lane_mbps=600,
                                       observed_at=now - timedelta(hours=1),
                                       sample_at=now - timedelta(seconds=20),
                                       sample_progress_json=json.dumps({str(obj.id): 50}))
        session.add_all([item, state]); session.flush()

        rate, fresh = real_worker._continuous_aggregate_rate_sample(
            session, state, [item.id], now=now,
        )

        assert (rate, fresh) == (600, False)
        assert state.sample_at == now
        assert state.observed_at == now - timedelta(hours=1)
        assert session.scalar(select(func.count(TransferLaneMeasurement.id))) == 0


def test_aggregate_lane_rate_rebaselines_after_complete_active_object_rotation():
    """A completed cohort must never freeze independent lane sampling."""
    from app.main import TransferAutoscaleState

    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine)
    now = datetime(2026, 9, 22, tzinfo=timezone.utc)
    with Session() as session:
        source = Source(name="rotating-rate-window", s3_bucket="source", aws_region="us-east-1",
                        destination_bucket="destination")
        session.add(source); session.flush()
        wave = Wave(source_id=source.id, name="wave", max_bytes=200_000_000, restore_days=1,
                    restore_tier="BULK", status="TRANSFER_DRAINING")
        session.add(wave); session.flush()
        old = ObjectRecord(source_id=source.id, wave_id=wave.id, object_key="old.bin",
                           size_bytes=100_000_000, state=ObjectState.TRANSFERRED,
                           transfer_progress_bytes=100_000_000, transfer_progress_at=now)
        current = ObjectRecord(source_id=source.id, wave_id=wave.id, object_key="new.bin",
                               size_bytes=100_000_000, state=ObjectState.TRANSFERRING,
                               transfer_progress_bytes=10_000_000, transfer_progress_at=now)
        session.add_all([old, current]); session.flush()
        item = TransferQueueItem(source_id=source.id, wave_id=wave.id, object_id=current.id,
                                 size_bytes=current.size_bytes, state=TransferQueueState.LEASED)
        state = TransferAutoscaleState(
            source_id=source.id,
            observed_lane_mbps=700,
            observed_at=now - timedelta(days=4),
            sample_at=now - timedelta(seconds=20),
            sample_progress_json=json.dumps({str(old.id): 100_000_000}),
        )
        session.add_all([item, state]); session.flush()

        rate, fresh = real_worker._continuous_aggregate_rate_sample(
            session, state, [item.id], now=now,
        )
        assert (rate, fresh) == (700, False)
        assert state.sample_at == now
        assert json.loads(state.sample_progress_json) == {str(current.id): 10_000_000}
        assert state.observed_at == now - timedelta(days=4)

        current.transfer_progress_bytes = 60_000_000
        current.transfer_progress_at = now + timedelta(seconds=20)
        rate, fresh = real_worker._continuous_aggregate_rate_sample(
            session, state, [item.id], now=now + timedelta(seconds=20),
        )
        assert fresh is True and rate == 20.0
        assert session.scalar(select(func.count(TransferLaneMeasurement.id))) == 1


def test_aggregate_lane_rate_counts_only_overlap_during_partial_rotation():
    """New and completed objects cannot inflate or subtract lane throughput."""
    from app.main import TransferAutoscaleState

    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine)
    now = datetime(2026, 9, 22, tzinfo=timezone.utc)
    with Session() as session:
        source = Source(name="partial-rotation", s3_bucket="source", aws_region="us-east-1",
                        destination_bucket="destination")
        wave = Wave(source=source, name="wave", max_bytes=300_000_000, restore_days=1,
                    restore_tier="BULK", status="TRANSFER_DRAINING")
        session.add_all([source, wave]); session.flush()
        overlap = ObjectRecord(source_id=source.id, wave_id=wave.id, object_key="overlap.bin",
                               size_bytes=100_000_000, state=ObjectState.TRANSFERRING,
                               transfer_progress_bytes=60_000_000, transfer_progress_at=now)
        newcomer = ObjectRecord(source_id=source.id, wave_id=wave.id, object_key="new.bin",
                                size_bytes=100_000_000, state=ObjectState.TRANSFERRING,
                                transfer_progress_bytes=80_000_000, transfer_progress_at=now)
        session.add_all([overlap, newcomer]); session.flush()
        items = [TransferQueueItem(source_id=source.id, wave_id=wave.id, object_id=obj.id,
                                   size_bytes=obj.size_bytes, state=TransferQueueState.LEASED)
                 for obj in (overlap, newcomer)]
        state = TransferAutoscaleState(
            source_id=source.id, sample_at=now - timedelta(seconds=20),
            # One former object disappeared, overlap advanced 50 MB, newcomer
            # has no comparable baseline and must contribute zero.
            sample_progress_json=json.dumps({"999999": 100_000_000,
                                             str(overlap.id): 10_000_000}),
        )
        session.add_all([*items, state]); session.flush()

        rate, fresh = real_worker._continuous_aggregate_rate_sample(
            session, state, [item.id for item in items], now=now,
        )

        assert fresh is True
        assert rate == 20.0
        assert json.loads(state.sample_progress_json) == {
            str(overlap.id): 60_000_000, str(newcomer.id): 80_000_000,
        }


def test_autoscale_state_does_not_refresh_evidence_time_for_carried_rate():
    from app.main import TransferAutoscaleState

    observed_at = datetime(2026, 9, 18, tzinfo=timezone.utc)
    state = TransferAutoscaleState(source_id=1, observed_at=observed_at)
    controller = real_worker.LaneConcurrencyController(
        initial_workers=5, minimum_workers=5, link_mbps=1100,
    )
    controller.persist(
        state, active_workers=5, effective_cap=16, observed_mbps=700,
        sample_is_new=False, capacity_reason="healthy", reason="awaiting sample",
    )
    assert state.observed_at == observed_at


def test_critical_lane_also_requires_marginal_gain_before_repeated_growth():
    controller = CriticalConcurrencyController(
        initial_workers=8, link_mbps=1100, minimum_marginal_gain_mbps=20,
    )
    assert controller.desired_workers(30, critical=True, active_workers=8, observed_mbps=800)[0] == 8
    for _ in range(3):
        target, _reason = controller.desired_workers(30, critical=True, active_workers=8, observed_mbps=800)
    assert target == 9
    for _ in range(3):
        assert controller.desired_workers(30, critical=True, active_workers=9, observed_mbps=805)[0] == 9
    for _ in range(2):
        assert controller.desired_workers(30, critical=True, active_workers=9, observed_mbps=805)[0] == 9
    target, reason = controller.desired_workers(30, critical=True, active_workers=9, observed_mbps=805)
    assert target == 9
    assert "marginal gain" in (reason or "")


def test_terminal_queue_item_repairs_orphaned_lane_history_without_an_active_lease():
    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine)
    with Session() as session:
        source = Source(name="orphan-history", s3_bucket="source", aws_region="us-east-1",
                        destination_bucket="destination")
        session.add(source); session.flush()
        wave = Wave(source_id=source.id, name="wave", max_bytes=10, restore_days=1,
                    restore_tier="BULK", status="TRANSFER_DRAINING")
        session.add(wave); session.flush()
        obj = ObjectRecord(source_id=source.id, wave_id=wave.id, object_key="done", size_bytes=10,
                           state=ObjectState.TRANSFERRED, transferred_at=datetime.now(timezone.utc))
        batch = TransferDispatchBatch(source_id=source.id, wave_id=wave.id, state="CLAIMED")
        session.add_all([obj, batch]); session.flush()
        item = TransferQueueItem(source_id=source.id, wave_id=wave.id, object_id=obj.id,
                                 size_bytes=10, state=TransferQueueState.TRANSFERRED,
                                 transferred_at=obj.transferred_at)
        session.add(item); session.flush()
        segment = TransferLaneSegment(source_id=source.id, wave_id=wave.id,
                                      queue_item_id=item.id, started_at=obj.transferred_at)
        session.add(segment); session.commit()

        assert reconcile_continuous_lane_history(session, source) == (1, 1)
        assert segment.completed_at is not None
        assert segment.bytes_transferred == 10
        assert batch.state == "COMPLETED"


def test_final_expired_lease_is_recovered_and_requeues_a_dispatcher_after_interruption():
    """A final stranded lease must not require a pre-existing Raiju task."""
    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine)
    now = datetime.now(timezone.utc)
    with Session() as session:
        source = Source(name="expired-final-lease", s3_bucket="source", aws_region="us-east-1", destination_bucket="destination")
        session.add(source); session.flush()
        wave = Wave(source_id=source.id, name="wave", max_bytes=1024, restore_days=1, restore_tier="BULK", status="TRANSFER_DRAINING")
        session.add(wave); session.flush()
        obj = ObjectRecord(source_id=source.id, wave_id=wave.id, object_key="final.bin", size_bytes=1024,
                           state=ObjectState.TRANSFERRING, transfer_progress_at=now - timedelta(minutes=11))
        session.add(obj); session.flush()
        item = TransferQueueItem(source_id=source.id, wave_id=wave.id, object_id=obj.id, size_bytes=1024,
                                 state=TransferQueueState.LEASED, lease_owner="interrupted-raiju",
                                 lease_expires_at=now - timedelta(seconds=1))
        session.add(item); session.commit()

        stalled_lane = transfer_queue(session)["continuous_lane"]
        assert stalled_lane["stalled_items"] == 1
        assert stalled_lane["stalled"][0]["object_key"] == "final.bin"
        assert ensure_transfer_task(session, wave) is True
        session.commit()
        recovered = session.get(TransferQueueItem, item.id)
        assert recovered.state == TransferQueueState.MULTIPART_RESUME
        assert recovered.lease_owner is None
        assert session.scalar(select(Task.id).where(Task.wave_id == wave.id, Task.kind == "TRANSFER_CONTINUOUS")) is not None
        lane = transfer_queue(session)["continuous_lane"]
        assert lane["stalled_items"] == 0


def test_executor_owned_transfer_without_checkpoint_is_not_heartbeat_protected_forever():
    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine)
    now = datetime.now(timezone.utc)
    with Session() as session:
        source = Source(name="blocked-raiju", s3_bucket="source", aws_region="us-east-1", destination_bucket="destination")
        session.add(source); session.flush()
        wave = Wave(source_id=source.id, name="wave", max_bytes=1024, restore_days=1,
                    restore_tier="BULK", status="TRANSFER_DRAINING")
        session.add(wave); session.flush()
        stalled = ObjectRecord(source_id=source.id, wave_id=wave.id, object_key="stalled.bin",
                               size_bytes=1024, state=ObjectState.TRANSFERRING,
                               transfer_progress_at=now - timedelta(minutes=11))
        healthy = ObjectRecord(source_id=source.id, wave_id=wave.id, object_key="healthy.bin",
                               size_bytes=1024, state=ObjectState.TRANSFERRING,
                               transfer_progress_at=now - timedelta(seconds=30))
        session.add_all([stalled, healthy]); session.flush()
        items = [
            TransferQueueItem(source_id=source.id, wave_id=wave.id, object_id=obj.id,
                              size_bytes=obj.size_bytes, state=TransferQueueState.LEASED,
                              last_dispatched_at=now - timedelta(minutes=12))
            for obj in (stalled, healthy)
        ]
        session.add_all(items); session.flush()
        assert stalled_transfer_future_item_ids(
            session, [item.id for item in items], now=now
        ) == [items[0].id]


def test_cooperative_preemption_targets_lowest_remaining_raiju_and_honors_cooldown():
    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine)
    now = datetime(2026, 8, 28, 12, 0, tzinfo=timezone.utc)
    with Session() as session:
        source = Source(id=411, name="preemption", s3_bucket="source", aws_region="us-east-1", destination_bucket="destination")
        wave = Wave(id=412, source_id=source.id, name="wave", max_bytes=10_000, restore_days=1, restore_tier="BULK", status="RESTORING")
        session.add_all([source, wave]); session.flush()
        normal_short = ObjectRecord(id=413, source_id=source.id, wave_id=wave.id, object_key="short", size_bytes=1_000_000,
                                    state=ObjectState.TRANSFERRING, transfer_progress_bytes=900_000, transfer_rate_mbps=10)
        normal_long = ObjectRecord(id=414, source_id=source.id, wave_id=wave.id, object_key="long", size_bytes=1_000_000,
                                   state=ObjectState.TRANSFERRING, transfer_progress_bytes=0, transfer_rate_mbps=10)
        urgent = ObjectRecord(id=415, source_id=source.id, wave_id=wave.id, object_key="urgent", size_bytes=100,
                              state=ObjectState.RESTORED)
        session.add_all([normal_short, normal_long, urgent]); session.flush()
        short_item = TransferQueueItem(id=416, source_id=source.id, wave_id=wave.id, object_id=normal_short.id, size_bytes=1_000_000,
                                       state=TransferQueueState.LEASED, priority_score=20)
        long_item = TransferQueueItem(id=417, source_id=source.id, wave_id=wave.id, object_id=normal_long.id, size_bytes=1_000_000,
                                      state=TransferQueueState.LEASED, priority_score=20)
        urgent_item = TransferQueueItem(id=418, source_id=source.id, wave_id=wave.id, object_id=urgent.id, size_bytes=100,
                                        state=TransferQueueState.READY, priority_score=95)
        session.add_all([short_item, long_item, urgent_item]); session.flush()

        target = choose_cooperative_preemption_target(
            session, source.id, [short_item.id, long_item.id], urgent_item, 90, now
        )
        assert target.id == short_item.id
        assert target.preemption_count == 1
        assert target.preemption_cooldown_until == now + timedelta(seconds=60)
        assert target.preemption_successor_item_id == urgent_item.id
        assert target.preemption_requested_at == now
        # The second urgent admission remains eligible, but does not churn
        # the already selected normal Raiju before its cooperative handoff.
        assert choose_cooperative_preemption_target(
            session, source.id, [short_item.id, long_item.id], urgent_item, 90, now + timedelta(seconds=1)
        ) is None


def test_remote_discovery_has_a_durable_observable_queue_and_adaptive_throttle():
    columns = DiscoveryJob.__table__.columns
    assert {"source_id", "state", "available_at", "lease_expires_at", "attempts", "error", "completed_at", "checkpoint_pages_completed", "checkpoint_objects_observed", "checkpoint_bytes_observed", "checkpoint_prefix", "checkpoint_recorded_at"} <= set(columns.keys())
    worker = Path("app/real_worker.py").read_text(encoding="utf-8")
    assert "def claim_discovery_job" in worker
    assert "DISCOVERY_REQUEST_INTERVAL_SECONDS = 0.1" in worker
    assert "DISCOVERY_MAX_THROTTLE_RETRIES = 5" in worker
    assert "discovery_wait(session, job, min(30, 2 ** throttle_attempt))" in worker
    app_source = Path("app/main.py").read_text(encoding="utf-8")
    assert '@app.get("/api/discovery-queue")' in app_source
    assert "def discovery_queue(limit: int = 5" in app_source
    assert "focus_job_id: int | None = None" in app_source
    assert "DiscoveryJob.id == focus_job_id" in app_source
    assert "limit = min(max(limit, 1), 5)" in app_source
    assert "Remote discovery cannot replace or merge an existing inventory" in app_source
    assert '"objects_observed": job.checkpoint_objects_observed' in app_source
    assert '"pages_completed": job.checkpoint_pages_completed' in app_source
    assert '"bytes_observed": job.checkpoint_bytes_observed' in app_source
    assert '"current_prefix": (None if job.mode == incremental_pipeline.JOB_MODE' in app_source
    assert "and job.checkpoint_prefix and '/' not in job.checkpoint_prefix" in app_source
    assert 'else job.checkpoint_prefix)' in app_source
    assert '"checkpoint_recorded_at": job.checkpoint_recorded_at' in app_source


def test_discovery_job_cancellation_preserves_checkpoint_and_stops_worker():
    from app.main import cancel_discovery_job

    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine)
    with Session() as session:
        source = Source(name="cancel-probe", s3_bucket="bucket", aws_region="us-east-1",
                        destination_bucket="destination", status="DISCOVERED")
        job = DiscoveryJob(source=source, mode="INTELLIGENT_TIERING_ARCHIVE_PROBE",
                           state=TaskState.RUNNING, checkpoint_objects_observed=25,
                           checkpoint_pages_completed=1, worker_id="raikou")
        session.add(job)
        session.commit()
        result = cancel_discovery_job(job.id, session=session)
        assert result["state"] == TaskState.CANCELLED
        assert job.completed_at is not None and job.lease_expires_at is None
        assert job.checkpoint_objects_observed == 25
        assert source.status == "DISCOVERED"
        with pytest.raises(real_worker.DiscoveryJobCancelled):
            real_worker.ensure_discovery_job_active(session, job)
        with pytest.raises(HTTPException) as error:
            cancel_discovery_job(job.id, session=session)
        assert error.value.status_code == 409


def test_cancelling_regular_discovery_clears_source_running_state():
    from app.main import cancel_discovery_job

    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine)
    with Session() as session:
        source = Source(name="cancel-list", s3_bucket="bucket", aws_region="us-east-1",
                        destination_bucket="destination", status="DISCOVERING",
                        discovery_started_at=datetime.now(timezone.utc) - timedelta(seconds=30))
        job = DiscoveryJob(source=source, mode="REMOTE_LIST", state=TaskState.RUNNING,
                           checkpoint_pages_completed=5, checkpoint_objects_observed=5000)
        session.add(job)
        session.commit()
        cancel_discovery_job(job.id, session=session)
        assert source.status == "DISCOVERY_FAILED"
        assert source.discovery_started_at is None
        assert source.discovery_elapsed_seconds >= 29
        assert job.checkpoint_pages_completed == 5


def test_rediscovery_preserves_migration_evidence_and_requires_a_justification():
    assert {"last_discovery_mode", "discovery_generation"} <= set(Source.__table__.columns.keys())
    assert {"is_rediscovery", "justification", "objects_new", "objects_updated", "objects_changed"} <= set(DiscoveryJob.__table__.columns.keys())
    assert {"source_id", "object_key", "change_type", "previous_size_bytes", "current_size_bytes"} <= set(DiscoveryChange.__table__.columns.keys())
    app_source = Path("app/main.py").read_text(encoding="utf-8")
    assert '@app.post("/api/sources/{source_id}/rediscovery")' in app_source
    assert '@app.post("/api/sources/{source_id}/rediscovery/inventory/manifest")' in app_source
    assert "Rediscovery justification must contain more than 10 characters" in app_source
    assert "Do not silently repoint" in app_source


def test_modified_source_reprocessing_creates_an_eligible_successor_revision():
    object_columns = set(ObjectRecord.__table__.columns.keys())
    change_columns = set(DiscoveryChange.__table__.columns.keys())
    assert {"is_current_revision", "previous_object_id", "superseded_at"} <= object_columns
    assert {"reprocessed_object_id", "reprocessed_at", "current_version_id", "current_last_modified"} <= change_columns
    app_source = Path("app/main.py").read_text(encoding="utf-8")
    assert '@app.post("/api/sources/{source_id}/discovery-changes/reprocess-modified")' in app_source
    assert "Validate OCI destination after the latest rediscovery" in app_source
    assert "MODIFIED_SOURCE_REPROCESS_QUEUED" in app_source
    page = Path("app/static/index.html").read_text(encoding="utf-8")
    assert "Preparar nova transferência" in page
    assert "reprocessModifiedDiscoveryObjects" in page


def test_deleting_an_unexecuted_source_removes_all_derived_records_in_order():
    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine)
    with Session() as session:
        source = Source(name="delete-preview", s3_bucket="source", aws_region="us-east-1", destination_bucket="destination")
        session.add(source); session.flush()
        # SQLite only auto-increments an exact INTEGER primary key; production
        # uses PostgreSQL sequences for these BIGINT identifiers.
        job = DiscoveryJob(id=100, source_id=source.id)
        run = DynamicPipelineRun(id=101, source_id=source.id)
        session.add_all([job, run]); session.flush()
        wave = Wave(id=102, source_id=source.id, pipeline_run_id=run.id, name="planned", max_bytes=1, restore_days=1, restore_tier="BULK")
        session.add(wave); session.flush()
        obj = ObjectRecord(id=103, source_id=source.id, object_key="key", size_bytes=1, wave_id=wave.id, state=ObjectState.WAVE_ASSIGNED)
        session.add(obj); session.flush()
        attempt = RestoreAttempt(id=104, wave_id=wave.id, aws_region="us-east-1")
        session.add(attempt); session.flush()
        session.add_all([
            RestoreObjectResult(id=105, attempt_id=attempt.id, object_id=obj.id), Task(id=106, wave_id=wave.id, kind="SUBMIT_BATCH_RESTORE"),
            DiscoveryChange(id=107, source_id=source.id, discovery_job_id=job.id, object_key="key"),
            Event(id=108, source_id=source.id, wave_id=wave.id, kind="TEST", message="preview"),
        ])
        session.commit()
        deleted = delete_unexecuted_source_data(session, source.id)
        session.delete(source); session.commit()
        assert deleted["discovery_jobs"] == 1
        assert deleted["objects"] == 1
        assert session.scalar(select(Source.id).where(Source.id == source.id)) is None
        assert session.scalar(select(DiscoveryJob.id).where(DiscoveryJob.source_id == source.id)) is None


def test_restore_diagnostics_distinguish_already_in_progress_from_real_failures():
    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine)
    with Session() as session:
        source = Source(id=201, name="diagnosis", s3_bucket="source", aws_region="us-east-1", destination_bucket="destination")
        wave = Wave(id=202, source_id=source.id, name="wave", max_bytes=3, restore_days=1, restore_tier="BULK")
        session.add_all([source, wave]); session.flush()
        objects = [ObjectRecord(id=203 + index, source_id=source.id, wave_id=wave.id,
                                object_key=f"key-{index}", size_bytes=1) for index in range(3)]
        session.add_all(objects); session.flush()
        attempt = RestoreAttempt(id=206, wave_id=wave.id, aws_region="us-east-1", expected_objects=3)
        session.add(attempt); session.flush()
        session.add_all([
            RestoreObjectResult(id=207, attempt_id=attempt.id, object_id=objects[0].id, task_status="SUCCEEDED"),
            RestoreObjectResult(id=208, attempt_id=attempt.id, object_id=objects[1].id, task_status="FAILED",
                                http_status=409, error_code="RestoreAlreadyInProgress",
                                error_message="Object restore is already in progress"),
            RestoreObjectResult(id=209, attempt_id=attempt.id, object_id=objects[2].id, task_status="FAILED",
                                http_status=403, error_code="AccessDenied", error_message="Access denied"),
        ])
        session.commit()
        diagnosis = restore_result_diagnostics(session, attempt.id)
        assert diagnosis["raw_succeeded"] == 1
        assert diagnosis["accepted_equivalent"] == 1
        assert diagnosis["effective_accepted"] == 2
        assert diagnosis["unexpected_failed"] == 1
        assert diagnosis["action_required"] is True
        assert diagnosis["reasons"][0]["code"] in {"AccessDenied", "RestoreAlreadyInProgress"}
        access_denied = next(reason for reason in diagnosis["reasons"] if reason["code"] == "AccessDenied")
        assert access_denied["sample_keys"] == ["key-2"]


def test_restore_diagnostics_accept_an_already_running_restore_without_resubmission():
    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine)
    with Session() as session:
        source = Source(id=211, name="overlap", s3_bucket="source", aws_region="us-east-1", destination_bucket="destination")
        wave = Wave(id=212, source_id=source.id, name="wave", max_bytes=1, restore_days=1, restore_tier="BULK")
        obj = ObjectRecord(id=213, source_id=source.id, wave_id=wave.id, object_key="shared/key", size_bytes=1)
        attempt = RestoreAttempt(id=214, wave_id=wave.id, aws_region="us-east-1", expected_objects=1)
        session.add_all([source, wave, obj, attempt]); session.flush()
        session.add(RestoreObjectResult(id=215, attempt_id=attempt.id, object_id=obj.id, task_status="FAILED",
                                        http_status=409, error_code="RestoreAlreadyInProgress",
                                        error_message="Object restore is already in progress"))
        session.commit()
        diagnosis = restore_result_diagnostics(session, attempt.id)
        assert diagnosis["effective_accepted"] == 1
        assert diagnosis["unexpected_failed"] == 0
        assert diagnosis["action_required"] is False
        assert "do not submit another restore job" in diagnosis["recommended_action"]


def test_frontend_marks_rediscovery_as_a_controlled_operation():
    page = Path("app/static/index.html").read_text(encoding="utf-8")
    assert 'id="source-discovery-action"' in page
    assert "Executar re-discovery" in page
    assert "rediscovery-justification" in page
    assert "discovery-origin-tag" in page


def test_large_inventory_uses_keyset_pagination_and_production_indexes():
    indexes = {index.name for index in ObjectRecord.__table__.indexes}
    assert {"ix_objects_source_key_id", "ix_objects_source_state_key_id"} <= indexes
    app_source = Path("app/main.py").read_text(encoding="utf-8")
    assert "Read inventory with keyset pagination" in app_source
    assert 'ObjectRecord.object_key > after_key' in app_source
    script = Path("scripts/create-discovery-indexes.sh").read_text(encoding="utf-8")
    assert "CREATE INDEX CONCURRENTLY" in script


def test_inventory_etag_returns_not_modified_and_changes_with_object_state():
    import app.main as main
    from fastapi.responses import Response

    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine)
    with Session() as session:
        source = Source(name="etag-inventory", s3_bucket="etag-bucket", aws_region="us-east-1",
                        destination_bucket="destination")
        session.add(source)
        session.flush()
        obj = ObjectRecord(source_id=source.id, object_key="one.bin", size_bytes=1,
                           storage_class="STANDARD", state=ObjectState.DISCOVERED,
                           is_current_revision=True)
        session.add(obj)
        session.commit()

        def read(headers):
            response = Response()
            payload = main.list_inventory(
                source.id, request=SimpleNamespace(headers=headers), response=response,
                limit=10, offset=0, after_key="", after_id=0, search="", session=session,
            )
            return response, payload

        first, payload = read({})
        assert payload["items"][0]["state"] == ObjectState.DISCOVERED
        assert first.headers["ETag"].startswith('"')
        assert first.headers["Cache-Control"] == "private, no-cache"
        unchanged, cached = read({"if-none-match": first.headers["ETag"]})
        assert unchanged.status_code == 304 and cached is None
        obj.state = ObjectState.RESTORED
        session.commit()
        changed, current = read({"if-none-match": first.headers["ETag"]})
        assert changed.status_code == 200
        assert changed.headers["ETag"] != first.headers["ETag"]
        assert current["items"][0]["state"] == ObjectState.RESTORED


def test_inventory_page_can_skip_the_expensive_total_without_changing_legacy_default():
    import app.main as main
    engine = create_engine('sqlite+pysqlite:///:memory:')
    Base.metadata.create_all(engine)
    with sessionmaker(bind=engine)() as session:
        source=Source(name='count-optional',s3_bucket='bucket',aws_region='us-east-1',destination_bucket='dest')
        session.add(source);session.flush()
        session.add_all([ObjectRecord(source_id=source.id,object_key=key,size_bytes=1,
            storage_class='STANDARD',state=ObjectState.DISCOVERED,is_current_revision=True) for key in ('one','two')])
        session.commit()
        statements=[]
        def capture(_connection,_cursor,sql,*_args):statements.append(' '.join(sql.lower().split()))
        event.listen(engine,'before_cursor_execute',capture)
        try:
            page=main.list_inventory(source.id,request=SimpleNamespace(headers={}),response=Response(),
                limit=1,offset=0,after_key='',after_id=0,search='',session=session,include_total=False)
        finally:
            event.remove(engine,'before_cursor_execute',capture)
        assert page['total'] is None and len(page['items'])==1 and page['next_cursor'] is not None
        assert not any('count(' in sql for sql in statements)
        legacy=main.list_inventory(source.id,request=SimpleNamespace(headers={}),response=Response(),
            limit=1,offset=0,after_key='',after_id=0,search='',session=session)
        assert legacy['total']==2


def test_inventory_filters_are_scoped_and_keep_literal_prefix_with_keyset_navigation():
    import app.main as main
    from fastapi.responses import Response

    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    with sessionmaker(bind=engine)() as session:
        source = Source(name="filtered-inventory", s3_bucket="bucket", aws_region="us-east-1",
                        destination_bucket="destination")
        session.add(source)
        session.flush()
        session.add_all([
            ObjectRecord(source_id=source.id, object_key="data_%/archived", size_bytes=2 * 1048576,
                         storage_class="INTELLIGENT_TIERING", archive_status="ARCHIVE_ACCESS",
                         state=ObjectState.DISCOVERED, is_current_revision=True),
            ObjectRecord(source_id=source.id, object_key="data_%/unknown", size_bytes=3 * 1048576,
                         storage_class="INTELLIGENT_TIERING", state=ObjectState.DISCOVERED,
                         is_current_revision=True),
            ObjectRecord(source_id=source.id, object_key="data_X/normal", size_bytes=1048576,
                         storage_class="STANDARD", state=ObjectState.VERIFIED,
                         is_current_revision=True),
        ])
        session.commit()

        def read(**filters):
            return main.list_inventory(source.id, request=SimpleNamespace(headers={}), response=Response(),
                                       limit=1, offset=0, after_key="", after_id=0,
                                       search=filters.pop("search", ""),
                                       session=session, **filters)

        first = read(prefix="data_%/", storage_class="INTELLIGENT_TIERING",
                     state="DISCOVERED", min_size_bytes=2 * 1048576)
        assert first["total"] == 2 and first["items"][0]["archive_status"] == "ARCHIVE_ACCESS"
        assert first["next_cursor"] is not None
        next_page = main.list_inventory(source.id, request=SimpleNamespace(headers={}), response=Response(),
                                        limit=1, offset=0, after_key=first["next_cursor"]["object_key"],
                                        after_id=first["next_cursor"]["id"], search="", prefix="data_%/",
                                        session=session)
        assert [item["key"] for item in next_page["items"]] == ["data_%/unknown"]
        assert [item["key"] for item in read(archive_status="UNOBSERVED")["items"]] == ["data_%/unknown"]
        assert [item["key"] for item in read(archive_status="ARCHIVE_ACCESS")["items"]] == ["data_%/archived"]
        assert [item["key"] for item in read(max_size_bytes=1048576)["items"]] == ["data_X/normal"]
        assert [item["key"] for item in read(search="data_%")["items"]] == ["data_%/archived"]
        assert read(search="data_%")["total"] == 2
        assert read(search="data_X")["total"] == 1
        with pytest.raises(HTTPException) as invalid:
            read(state="NOT_A_STATE")
        assert invalid.value.status_code == 422
        with pytest.raises(HTTPException) as oversized:
            read(min_size_bytes=2**63)
        assert oversized.value.status_code == 422


def test_inventory_class_and_archive_indexes_have_an_online_upgrade_path():
    indexes = {index.name for index in ObjectRecord.__table__.indexes}
    script = Path("scripts/create-discovery-indexes.sh").read_text(encoding="utf-8")
    for name in ("ix_objects_source_class_key_id", "ix_objects_it_archive_key_id"):
        assert name in indexes
        assert f"CREATE INDEX CONCURRENTLY IF NOT EXISTS {name}" in script


def test_wave_list_etag_tracks_operational_status_and_preserves_internal_call():
    import app.main as main
    from fastapi.responses import Response

    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    with sessionmaker(bind=engine)() as session:
        source = Source(name="etag-wave", s3_bucket="etag-bucket", aws_region="us-east-1",
                        destination_bucket="destination")
        session.add(source)
        session.flush()
        wave = Wave(source_id=source.id, name="etag-wave-001", max_bytes=1,
                    restore_days=1, restore_tier="BULK", status="READY_FOR_RESTORE")
        session.add(wave)
        session.commit()

        def read(headers):
            response = Response()
            payload = main.list_waves(source.id, session=session,
                                      request=SimpleNamespace(headers=headers), response=response)
            return response, payload

        first, payload = read({})
        assert payload[0]["status"] == "READY_FOR_RESTORE"
        assert main.list_waves(source.id, session=session)[0]["id"] == wave.id
        unchanged, cached = read({"if-none-match": first.headers["ETag"]})
        assert unchanged.status_code == 304 and cached is None
        wave.status = "RESTORING"
        session.commit()
        changed, current = read({"if-none-match": first.headers["ETag"]})
        assert changed.status_code == 200
        assert changed.headers["ETag"] != first.headers["ETag"]
        assert current[0]["status"] == "RESTORING"


def test_wave_timeline_uses_persisted_milestones_and_marks_skipped_restore():
    from app.main import wave_operational_timeline

    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    with sessionmaker(bind=engine)() as session:
        created = datetime(2026, 11, 30, 12, tzinfo=timezone.utc)
        source = Source(name="timeline-source", s3_bucket="source", aws_region="us-east-1",
                        destination_bucket="destination", status="DISCOVERED",
                        discovery_completed_at=created - timedelta(hours=1))
        session.add(source)
        session.flush()
        wave = Wave(source_id=source.id, name="timeline-wave", max_bytes=1,
                    restore_days=1, restore_tier="BULK", created_at=created)
        session.add(wave)
        session.flush()
        session.add_all([
            Event(source_id=source.id, wave_id=wave.id, kind="BATCH_RESTORE_SUBMITTED",
                  message="Submitted", created_at=created + timedelta(minutes=2)),
            Event(source_id=source.id, wave_id=wave.id, kind="RESTORE_REQUEST_ACCEPTED",
                  message="Accepted", created_at=created + timedelta(minutes=3)),
        ])
        attempt = RestoreAttempt(wave_id=wave.id, aws_region="us-east-1", job_id="job-123",
                                 manifest_key="control/manifest.csv")
        session.add(attempt)
        session.commit()

        timing = {"requested_at": created + timedelta(minutes=2), "requested_objects": 1,
                  "available_objects": 1, "first_available_at": created + timedelta(minutes=6),
                  "last_available_at": created + timedelta(minutes=6)}
        stages = wave_operational_timeline(
            session, wave, requires_restore=True, attempts=[attempt], timing=timing,
            transfer_started_at=None, transfer_completed_at=None, transferred_files=0,
            adopted_files=0, total_objects=1, integrity_verified=0, integrity_failed=0,
            integrity_last_at=None,
        )
        by_code = {stage["code"]: stage for stage in stages}
        assert [stage["code"] for stage in stages] == ["DISCOVERY", "WAVE", "MANIFEST", "BATCH",
                                                         "RESTORE", "AVAILABILITY", "TRANSFER", "VALIDATION"]
        assert by_code["MANIFEST"]["state"] == "RECORDED" and by_code["MANIFEST"]["at"] is None
        assert by_code["BATCH"]["state"] == "RECORDED" and by_code["BATCH"]["at"] is not None
        assert by_code["RESTORE"]["state"] == "RECORDED"
        assert by_code["AVAILABILITY"]["state"] == "RECORDED"
        assert by_code["TRANSFER"]["state"] == "PENDING"

        no_restore = wave_operational_timeline(
            session, wave, requires_restore=False, attempts=[], timing={},
            transfer_started_at=None, transfer_completed_at=None, transferred_files=0,
            adopted_files=1, total_objects=1, integrity_verified=0, integrity_failed=0,
            integrity_last_at=None,
        )
        skipped = {stage["code"]: stage for stage in no_restore}
        assert all(skipped[code]["state"] == "NOT_REQUIRED" for code in
                   ("MANIFEST", "BATCH", "RESTORE", "AVAILABILITY", "TRANSFER"))

        wave.restore_reapproval_required = True
        wave.restore_reapproval_detected_at = created + timedelta(days=1)
        reapproval = wave_operational_timeline(
            session, wave, requires_restore=True, attempts=[attempt], timing=timing,
            transfer_started_at=None, transfer_completed_at=None, transferred_files=0,
            adopted_files=0, total_objects=1, integrity_verified=0, integrity_failed=0,
            integrity_last_at=None,
        )
        assert {stage["code"]: stage for stage in reapproval}["AVAILABILITY"]["state"] == "REAPPROVAL_REQUIRED"
        wave.restore_reapproval_required = False
        wave.status = "RESTORE_PERMISSION_VALIDATED"
        certification = wave_operational_timeline(
            session, wave, requires_restore=True, attempts=[attempt], timing=timing,
            transfer_started_at=None, transfer_completed_at=None, transferred_files=0,
            adopted_files=0, total_objects=1, integrity_verified=0, integrity_failed=0,
            integrity_last_at=None,
        )
        certified = {stage["code"]: stage for stage in certification}
        assert all(certified[code]["state"] == "NOT_REQUIRED" for code in
                   ("AVAILABILITY", "TRANSFER", "VALIDATION"))


def test_wave_report_exposes_timeline_without_provider_calls():
    import app.main as main

    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    with sessionmaker(bind=engine)() as session:
        source = Source(name="report-timeline", s3_bucket="source", aws_region="us-east-1",
                        destination_bucket="destination", status="DISCOVERED")
        session.add(source)
        session.flush()
        wave = Wave(source_id=source.id, name="report-timeline-wave", max_bytes=1,
                    restore_days=1, restore_tier="BULK", status="READY_FOR_RESTORE")
        session.add(wave)
        session.flush()
        session.add(ObjectRecord(source_id=source.id, wave_id=wave.id, object_key="file.bin",
                                 size_bytes=1, storage_class="STANDARD", state=ObjectState.WAVE_ASSIGNED))
        session.commit()

        report = main.wave_report(wave.id, session=session)
        assert report["timeline"][0]["code"] == "DISCOVERY"
        assert report["timeline"][1]["code"] == "WAVE"
        assert report["timeline"][2]["state"] == "NOT_REQUIRED"
        assert report["timeline"][-2]["code"] == "TRANSFER"


def test_inventory_health_distinguishes_old_complete_and_incomplete_rediscovery():
    from app.main import discovery_inventory_health

    now = datetime(2026, 11, 30, tzinfo=timezone.utc)
    source = SimpleNamespace(status="DISCOVERED", discovery_completed_at=now - timedelta(days=8),
                             discovery_continuation_token=None)
    old = discovery_inventory_health(source, now=now)
    assert old["state"] == "OLD" and old["age_seconds"] == 8 * 86400
    source.discovery_completed_at = (now - timedelta(days=2)).replace(tzinfo=None)
    assert discovery_inventory_health(source, now=now)["state"] == "CURRENT"
    source.discovery_completed_at = now - timedelta(days=8)
    source.status = "DISCOVERING"
    assert discovery_inventory_health(source, now=now)["state"] == "UPDATING"
    source.status = "DISCOVERY_FAILED"
    source.discovery_continuation_token = "opaque-token"
    failed = discovery_inventory_health(source, now=now)
    assert failed["state"] == "FAILED_REDISCOVERY" and failed["has_partial_run"]
    source.discovery_completed_at = None
    assert discovery_inventory_health(source, now=now)["state"] == "INCOMPLETE"
    source.status = "DISCOVERING"
    assert discovery_inventory_health(source, now=now)["state"] == "IN_PROGRESS"
    source.status = "CONFIGURED"
    assert discovery_inventory_health(source, now=now)["state"] == "NOT_DISCOVERED"


def test_s3_inventory_manifest_is_streamed_by_a_durable_discovery_job():
    columns = DiscoveryJob.__table__.columns
    assert {"mode", "inventory_manifest_uri", "inventory_file_index", "inventory_rows_completed"} <= set(columns.keys())
    worker = Path("app/real_worker.py").read_text(encoding="utf-8")
    assert "def import_s3_inventory_manifest" in worker
    assert "S3 Inventory shard" in worker
    assert "job.inventory_rows_completed = row_number" in worker
    assert "job.checkpoint_objects_observed += len(pending)" in worker
    assert "job.checkpoint_pages_completed += 1" in worker
    assert "job.checkpoint_recorded_at = utcnow()" in worker
    assert 'elif discovery_job.mode == "S3_INVENTORY_MANIFEST"' in worker
    app_source = Path("app/main.py").read_text(encoding="utf-8")
    assert '@app.post("/api/sources/{source_id}/inventory/manifest")' in app_source


def test_discovery_queue_renders_execution_checkpoint_and_expandable_errors():
    page = Path("app/static/index.html").read_text(encoding="utf-8")
    assert "function discoveryCheckpoint(j)" in page
    assert "j.objects_observed" in page
    assert 'class="discovery-checkpoint-pages"' in page
    assert 'class="discovery-checkpoint-objects"' in page
    assert "copy('noCheckpoint')" in page
    assert "function discoveryMessages(job)" in page
    assert 'class="discovery-messages"' in page
    assert "discoveryQueue.openHistoryHelp" in page
    discovery_panel = Path("app/static/console-discovery-panel.js").read_text(encoding="utf-8")
    assert '/static/console-discovery-panel.js' in page
    assert "'messages'" in discovery_panel and "discoveryMessages(job)" in discovery_panel


def test_discovery_queue_returns_only_the_latest_execution_per_source_with_history():
    import app.main as main

    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine)
    with Session() as session:
        source = Source(name="source-discovery-history", s3_bucket="history", aws_region="us-east-1",
                        destination_bucket="destination")
        session.add(source)
        session.flush()
        session.add_all([
            DiscoveryJob(source_id=source.id, state=TaskState.FAILED, attempts=1, error="first denial"),
            DiscoveryJob(source_id=source.id, state=TaskState.FAILED, attempts=1, error="second denial"),
            DiscoveryJob(source_id=source.id, state=TaskState.SUCCEEDED, attempts=1),
        ])
        session.commit()

        rows = main.discovery_queue(session=session)

        assert len(rows) == 1
        assert rows[0]["state"] == TaskState.SUCCEEDED
        assert [entry["state"] for entry in rows[0]["history"]] == [
            TaskState.FAILED, TaskState.FAILED, TaskState.SUCCEEDED,
        ]


def test_inventory_file_import_is_batched_and_never_calls_aws_discovery():
    source = Path("app/main.py").read_text(encoding="utf-8")
    start = source.index("def upload_inventory_file")
    end = source.index("\n\n@app.post(\"/api/sources/{source_id}/discovery\")", start)
    handler = source[start:end]
    assert "bulk_insert_mappings(ObjectRecord, pending)" in handler
    assert '"destination_object_key": resolve_destination_object_key(source, key)' in handler
    assert "gzip.GzipFile" in handler
    assert "object_key/Key and size_bytes/Size" in handler
    assert '"INVENTORY_FILE_IMPORTED"' in handler
    assert "without AWS discovery" in handler


def test_every_bulk_discovery_path_freezes_the_destination_route_before_insert():
    """Bulk mappings bypass ORM defaults, so every producer must route rows explicitly."""
    worker = Path("app/real_worker.py").read_text(encoding="utf-8")
    manifest_start = worker.index("def import_s3_inventory_manifest")
    remote_start = worker.index("def remote_discover", manifest_start)
    manifest = worker[manifest_start:remote_start]
    remote_end = worker.index("\n\ndef ", remote_start)
    remote = worker[remote_start:remote_end]
    route_expression = '"destination_object_key": resolve_destination_object_key(source,'
    assert route_expression in manifest
    assert route_expression in remote
    assert "session.bulk_insert_mappings(ObjectRecord, pending)" in manifest
    assert "session.bulk_insert_mappings(ObjectRecord, pending_rows)" in remote


def test_discovery_worker_recovers_an_interrupted_checkpoint_without_counting_downtime():
    worker = Path("app/real_worker.py").read_text(encoding="utf-8")
    assert 'Source.status == "DISCOVERING"' in worker
    assert 'pending_source.status = "DISCOVERY_QUEUED"' in worker
    assert '"DISCOVERY_RECOVERED"' in worker
    assert "exact end unknowable" in worker


def test_startup_backfills_discovery_duration_for_historical_sources():
    source = Path("app/main.py").read_text(encoding="utf-8")
    assert "EXTRACT(EPOCH FROM (discovery_completed_at - discovery_requested_at))" in source
    assert "julianday(discovery_completed_at)" in source


def test_postgres_recovery_tool_requires_an_explicit_backup_and_confirmation():
    script = Path("scripts/restore-postgres.sh").read_text(encoding="utf-8")
    assert "--confirm-restore" in script
    assert "--backup" in script
    assert '[[ "$backup_file_real" == "$backup_root_real"/* ]]' in script
    assert "/usr/local/sbin/raijin-backup-postgres" in script
    assert "pg_restore" in script


def test_restore_expiry_uses_only_confirmed_head_evidence_without_rounding():
    expiry = 'expiry-date="Tue, 29 Dec 2026 02:35:00 +0300"'
    for header in (expiry, 'ongoing-request="true", '+expiry,
                   'ongoing-request="false", expiry-date="bad date"',
                   'ongoing-request="false", '+expiry+', '+expiry):
        assert restore_expiry_from_head_response({'Restore':header}) is None
    result = restore_expiry_from_head_response({'Restore':'ongoing-request="false", '+expiry})
    assert result.isoformat() == '2026-12-28T23:35:00+00:00'


def test_restore_poll_is_targeted_to_pending_wave_objects():
    assert should_poll_restore_with_head(10, 1_000)
    assert should_poll_restore_with_head(10_000, 1_000_000)
    assert restored_from_head_response({"Restore": 'ongoing-request="false", expiry-date="Fri, 22 Aug 2026 00:00:00 GMT"'})
    assert not restored_from_head_response({"Restore": 'ongoing-request="false"'})
    assert not restored_from_head_response({"Restore": 'ongoing-request="true"'})
    assert restore_expiry_from_head_response({"Restore": 'ongoing-request="false", expiry-date="Fri, 22 Aug 2026 00:00:00 GMT"'}).isoformat() == "2026-08-22T00:00:00+00:00"


def test_restore_poll_uses_the_source_bucket_after_orm_checkpoint_safety_refactor(monkeypatch):
    monkeypatch.setattr(real_worker, "utcnow", lambda: datetime(2026, 8, 21, tzinfo=timezone.utc))
    calls = []

    class S3:
        def head_object(self, **kwargs):
            calls.append(kwargs)
            return {"Restore": 'ongoing-request="false", expiry-date="Fri, 22 Aug 2026 00:00:00 GMT"'}

    connection = type("Connection", (), {"restore_poll_requests_per_second": 10, "restore_poll_concurrency": 10})()
    source = type("Source", (), {"s3_bucket": "archive-source", "aws_connection": connection})()
    obj = type("Object", (), {"id": 17, "object_key": "prefix/file.bin", "version_id": None})()
    ready, metrics = restored_pending_archives_from_head(S3(), source, [obj])
    assert calls == [{"Bucket": "archive-source", "Key": "prefix/file.bin"}]
    assert ready[17].isoformat() == "2026-08-22T00:00:00+00:00"
    assert metrics["requests"] == 1


def test_restore_models_preserve_attempt_and_per_object_evidence():
    assert {"restore_attempt_id", "restore_requested_at", "restored_at", "restore_expires_at"} <= set(ObjectRecord.__table__.columns.keys())
    assert {"job_id", "expected_objects", "succeeded_objects", "failed_objects", "report_manifest_key"} <= set(RestoreAttempt.__table__.columns.keys())
    assert {"attempt_id", "object_id", "task_status", "http_status", "error_code"} <= set(RestoreObjectResult.__table__.columns.keys())
    assert ObjectState.RESTORE_REQUEST_ACCEPTED == "RESTORE_REQUEST_ACCEPTED"


def test_intelligent_tiering_requires_restore_only_when_head_object_reports_archive_access():
    direct = SimpleNamespace(storage_class="INTELLIGENT_TIERING", archive_status=None)
    archive = SimpleNamespace(storage_class="INTELLIGENT_TIERING", archive_status="ARCHIVE_ACCESS")
    deep_archive = SimpleNamespace(storage_class="INTELLIGENT_TIERING", archive_status="deep archive access")
    glacier = SimpleNamespace(storage_class="GLACIER", archive_status=None)
    assert not object_requires_restore(direct)
    assert object_requires_restore(archive)
    assert object_requires_restore(deep_archive)
    assert object_requires_restore(glacier)


def test_wave_list_exposes_durable_restore_timing_without_per_wave_queries():
    source = Path("app/main.py").read_text(encoding="utf-8")
    start = source.index("def list_waves")
    end = source.index("\n\n@app.delete(\"/api/waves/{wave_id}\")", start)
    handler = source[start:end]
    assert "timing_by_wave" in handler
    assert '"restore_timing": timing_by_wave.get(wave.id, {})' in handler
    frontend = Path("app/static/index.html").read_text(encoding="utf-8")
    assert "const restoreLabel=x=>" in frontend
    assert "Restore em andamento" in frontend


def test_restore_preflight_blocks_source_region_mismatch_before_batch_submission():
    class Client:
        def head_bucket(self, Bucket):
            return {"ResponseMetadata": {"HTTPHeaders": {"x-amz-bucket-region": "sa-east-1"}}}

    source = type("Source", (), {"s3_bucket": "source", "aws_region": "us-east-1", "aws_bucket_region": None})()
    with pytest.raises(RuntimeError, match="region mismatch"):
        validate_restore_preflight(None, source, Client(), {"control_bucket": "control"})


def test_source_precheck_reads_private_endpoint_region_and_is_available_before_discovery():
    import app.main as main

    assert main.aws_s3_endpoint_region(
        "https://bucket.vpce-095c1db0ebd51cdd0-lq7qxvq7.s3.sa-east-1.vpce.amazonaws.com"
    ) == "sa-east-1"
    assert main.aws_s3_endpoint_region("https://s3.us-east-1.amazonaws.com") == "us-east-1"
    assert main.aws_s3_endpoint_region("https://s3.internal.example") is None
    source = Path("app/main.py").read_text(encoding="utf-8")
    assert "def precheck_source_aws_topology" in source
    assert '@app.post("/api/sources/{source_id}/aws-precheck")' in source
    assert "precheck_source_aws_topology(source)" in source[source.index("def create_source"):]
    worker = Path("app/real_worker.py").read_text(encoding="utf-8")
    remote = worker[worker.index("def remote_discover"):worker.index("\n\ndef ", worker.index("def remote_discover"))]
    assert "reported_bucket_region(s3, source.s3_bucket)" in remote
    assert "Source AWS region mismatch" in remote


def test_obsolete_source_region_sync_endpoint_is_not_exposed():
    source = Path("app/main.py").read_text(encoding="utf-8")
    assert "/sync-aws-region" not in source
    assert "def sync_source_aws_region" not in source


def test_dashboard_keeps_superseded_region_tasks_in_audit_but_not_as_active_alerts():
    source = Path("app/main.py").read_text(encoding="utf-8")
    start = source.index("def operations_overview")
    end = source.index("\n\ndef restore_queue_details", start)
    handler = source[start:end]
    assert 'task_counts["ACTIONABLE_FAILED"]' in handler
    assert "latest_task_id" in handler


def test_restore_submission_reports_the_failed_aws_stage_without_exposing_details():
    worker = Path("app/restore_submission.py").read_text(encoding="utf-8").replace("'", '"')
    assert 'restore_submission_error("preflight", error)' in worker
    assert 'restore_submission_error("manifest upload", error)' in worker
    assert 'restore_submission_error("S3 Batch job creation", error)' in worker


def test_real_worker_imports_the_runtime_namespace_reader_used_by_transfer_and_audit():
    worker = Path("app/real_worker.py").read_text(encoding="utf-8")
    assert "read_oci_runtime_config" in worker[worker.index("from app.main import ("):worker.index(")\n\n# Raiju")]


def test_raiju_recovers_only_legacy_namespace_blocked_transfers(monkeypatch):
    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    with sessionmaker(bind=engine)() as session:
        source = Source(name="legacy-namespace", s3_bucket="source", aws_region="us-east-1",
                        destination_bucket="destination", status="DISCOVERED")
        session.add(source); session.flush()
        wave = Wave(source_id=source.id, name="wave-001", max_bytes=1, restore_days=3,
                    restore_tier="BULK", status="FAILED")
        session.add(wave); session.flush()
        blocked = Task(wave_id=wave.id, kind="TRANSFER_CONTINUOUS", state=TaskState.FAILED,
                       error="RuntimeError: OCI Object Storage namespace is absent from runtime configuration")
        unrelated = Task(wave_id=wave.id, kind="TRANSFER_CONTINUOUS", state=TaskState.FAILED,
                         error="Access denied")
        session.add_all([blocked, unrelated]); session.commit()
        signer_type = type("Signer", (), {})
        monkeypatch.setattr(transfer_execution, "oci", SimpleNamespace(
            auth=SimpleNamespace(signers=SimpleNamespace(InstancePrincipalsSecurityTokenSigner=signer_type))
        ))
        monkeypatch.setattr(transfer_execution, "read_oci_runtime_config", lambda: {})
        monkeypatch.setattr(transfer_execution, "resolve_object_storage_namespace", lambda *_args: ("tenant", "AUTO_DISCOVERED"))

        assert transfer_execution.recover_legacy_namespace_blocked_transfers(session) == 1
        assert session.get(Task, blocked.id).state == TaskState.READY
        assert session.get(Task, blocked.id).error is None
        assert session.get(Task, unrelated.id).state == TaskState.FAILED
        assert session.get(Wave, wave.id).status == "TRANSFER_DRAINING"
        assert session.scalar(select(Event.id).where(Event.kind == "TRANSFER_NAMESPACE_AUTO_RECOVERED"))


def test_wave_report_returns_tasks_in_durable_execution_order():
    source = Path("app/main.py").read_text(encoding="utf-8")
    report = source[source.index("def wave_report"):source.index("\n\n@app.get(\"/api/waves/{wave_id}/cost-estimate\")")]
    assert 'select(Task).where(Task.wave_id == wave_id).order_by(Task.id)' in report
    assert 'for t in tasks' in report
    assert '"restore_requirement"' in report
    assert "archive_object_filter()" in report


def test_restore_polling_uses_the_same_control_prefix_as_submission_and_labels_report_errors():
    worker = Path("app/real_worker.py").read_text(encoding="utf-8")
    poll = worker[worker.index("def poll_restore"):worker.index("\n\ndef sha256_b64")]
    assert "operation = aws_operation_config(source, settings)" in poll
    assert "S3 Batch completion-report processing failed:" in poll
    assert "Raijin polling/report processing failed after AWS accepted" in worker


def test_source_region_is_discovered_and_cannot_be_manually_changed():
    source = Path("app/main.py").read_text(encoding="utf-8")
    creation = source[source.index('def create_source('):source.index('def update_source(')]
    update = source[source.index('def update_source('):source.index('@app.post("/api/sources/{source_id}/aws-precheck")')]
    assert 'detect_bucket_aws_region(connection, payload.s3_bucket, bootstrap)' in creation
    assert 'source_data["aws_region"] = bucket_region or' in creation
    assert 'a região da source é descoberta' in update.lower()


def test_prometheus_contract_contains_safe_operational_metrics(monkeypatch):
    class Data:
        def __getitem__(self, key):
            return {"tasks": {"failed": 2, "retrying": 3, "repeated_failures": 11, "stale_leases": 4}, "transfers": {"active_multipart_checkpoints": 5, "stalled": 6}, "events": {"failures_last_24h": 7}, "planning": {"restore_submission_deadline_missed": 10}, "restore_expiry": {"at_risk": 9, "waves": []}, "disk": {"free_bytes": 8}}[key]

    monkeypatch.setattr("app.main.observability", lambda _session: Data())
    response = prometheus_metrics(object())
    assert response.media_type.startswith("text/plain")
    assert "raijin_failed_tasks 2" in response.body.decode()
    body = response.body.decode()
    assert "raijin_repeated_failure_tasks 11" in body
    assert "raijin_api_recent_requests " in body
    assert "raijin_api_recent_server_errors " in body
    assert "raijin_api_recent_p95_seconds " in body
    assert "raijin_sse_subscribers " in body
    assert "raijin_sse_listener_connected " in body
    assert "raijin_sse_overflow_resyncs_total " in body
    assert "raijin_sse_recent_deliveries " in body
    assert "raijin_sse_local_delivery_p95_seconds " in body
    assert "raijin_active_multipart_checkpoints 5" in body
    assert "raijin_stale_task_leases 4" in body
    assert "raijin_stalled_transfers 6" in body
    assert "raijin_failures_last_24h 7" in body
    assert "raijin_restore_expiry_risk_waves 9" in body
    assert "raijin_restore_submission_deadline_missed_waves 10" in body


def test_destination_provenance_requires_s3_etag_and_last_modified_when_known():
    obj = type("Object", (), {"etag": "source-etag", "last_modified": datetime(2026, 8, 17, 12, 0, tzinfo=timezone.utc)})()
    headers = {"opc-meta-raijin-source-etag": "source-etag", "opc-meta-raijin-source-last-modified": "2026-08-17T12:00:00+00:00"}
    assert destination_provenance_matches(obj, headers)
    headers["opc-meta-raijin-source-last-modified"] = "2026-08-17T12:01:00+00:00"
    assert not destination_provenance_matches(obj, headers)


def test_aws_permission_evidence_keeps_denied_action_without_provider_secret_text():
    import app.main as main

    denied = type("AwsDenied", (Exception,), {"response": {
        "ResponseMetadata": {"HTTPStatusCode": 403, "RequestId": "req-123"},
        "Error": {"Code": "AccessDenied", "Message": (
            "User: arn:aws:sts::123456789012:assumed-role/migration/worker is not authorized "
            "to perform: s3:GetBucketLocation on resource: arn:aws:s3:::source-bucket "
            "token=private-value secret_access_key=another-private-value")},
    }})()
    evidence = main.aws_permission_error_evidence(
        denied, permission="s3:GetBucketLocation", resource="arn:aws:s3:::source-bucket"
    )
    assert evidence["http_status"] == 403
    assert evidence["aws_code"] == "AccessDenied"
    assert evidence["request_id"] == "req-123"
    assert "s3:GetBucketLocation" in evidence["message"]
    assert "arn:aws:s3:::source-bucket" in evidence["message"]
    assert "arn:aws:sts::123456789012:assumed-role/migration/worker" in evidence["message"]
    assert "private-value" not in str(evidence)
    assert "another-private-value" not in str(evidence)

    generic = main.aws_permission_error_evidence(RuntimeError("secret_access_key=private-value"))
    assert generic["message"] == "AWS probe failed: RuntimeError"
    assert "private-value" not in str(generic)
    echoed = main.bounded_aws_permission_evidence(
        exception="ClientError", status=403, raw_code="AccessDenied",
        raw_message="not authorized to perform: s3:GetObject on resource: "
                    "arn:aws:s3:::source-bucket/secret_access_key=private-value",
        request_id=None, permission="s3:GetObject", resource="arn:aws:s3:::source-bucket/*",
    )
    assert "private-value" not in str(echoed)
    assert "arn:aws:s3:::source-bucket/*" in echoed["message"]


def test_historical_permission_report_redacts_provider_text_on_read():
    import app.main as main

    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    with sessionmaker(bind=engine)() as session:
        project = MigrationProject(name="legacy-evidence")
        session.add(project)
        session.flush()
        report = {"project_id": project.id, "connections": [], "sources": [{"checks": [{
            "status": "FAILED", "validated_at": "2026-11-30T00:00:00Z",
            "permission": "s3:GetBucketLocation", "resource": "arn:aws:s3:::source-bucket",
            "evidence": {"exception": "ClientError", "http_status": 403,
                         "aws_code": "AccessDenied", "request_id": "req-123",
                         "message": "User: arn:aws:sts::123456789012:assumed-role/migration/worker "
                                    "is not authorized to perform: s3:GetBucketLocation "
                                    "on resource: arn:aws:s3:::source-bucket token=private-value"},
        }]}]}
        session.add(main.ProjectAwsPermissionReport(project_id=project.id, report_json=json.dumps(report)))
        session.commit()

        opened = main.get_migration_project_aws_permissions_report(project.id, session)
        evidence = opened["sources"][0]["checks"][0]["evidence"]
        assert evidence["message"].startswith("AWS denied s3:GetBucketLocation on arn:aws:s3:::source-bucket")
        assert "private-value" not in json.dumps(opened)
        assert "private-value" in session.get(main.ProjectAwsPermissionReport, project.id).report_json


def test_permission_report_runs_keep_prior_snapshot_and_scope_history_to_project():
    import app.main as main

    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    with sessionmaker(bind=engine)() as session:
        first_project = MigrationProject(name="permission-history-one")
        other_project = MigrationProject(name="permission-history-two")
        session.add_all([first_project, other_project])
        session.flush()
        first = {"project_id": first_project.id, "connections": [], "sources": [],
                 "counts": {"PASSED": 1, "FAILED": 0}}
        main.persist_project_aws_permission_report(session, first)
        first_run_id = first["report_run_id"]
        second = {"project_id": first_project.id, "connections": [], "sources": [],
                  "counts": {"PASSED": 2, "FAILED": 0}}
        main.persist_project_aws_permission_report(session, second)
        main.persist_project_aws_permission_report(session, {
            "project_id": other_project.id, "connections": [], "sources": [], "counts": {"PASSED": 0},
        })
        session.commit()

        listed = main.list_migration_project_aws_permission_report_runs(first_project.id, 20, None, session)
        assert [item["id"] for item in listed["items"]] == [second["report_run_id"], first_run_id]
        assert main.get_migration_project_aws_permission_report_run(
            first_project.id, first_run_id, session)["counts"]["PASSED"] == 1
        assert main.get_migration_project_aws_permission_report_run(
            first_project.id, first_run_id, session)["historical"] is True
        assert main.get_migration_project_aws_permissions_report(
            first_project.id, session)["counts"]["PASSED"] == 2
        with pytest.raises(HTTPException) as denied:
            main.get_migration_project_aws_permission_report_run(other_project.id, first_run_id, session)
        assert denied.value.status_code == 404


def test_permission_report_warns_when_local_source_scope_changes_after_validation():
    import app.main as main

    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    with sessionmaker(bind=engine)() as session:
        project = MigrationProject(name="scope-freshness")
        session.add(project)
        session.flush()
        source = Source(name="scope-freshness-source", s3_bucket="initial-bucket",
                        aws_region="us-east-1", destination_bucket="oci-bucket",
                        migration_project_id=project.id)
        session.add(source)
        session.flush()
        fingerprint = main.project_aws_permission_scope_fingerprint(session, project)
        report = {"project_id": project.id, "connections": [], "sources": [],
                  "scope_fingerprint": fingerprint, "counts": {"PASSED": 1}}
        main.persist_project_aws_permission_report(session, report)
        session.commit()

        current = main.get_migration_project_aws_permissions_report(project.id, session)
        assert current["scope_changed_since_validation"] is False
        source.s3_bucket = "changed-bucket"
        session.commit()
        changed = main.get_migration_project_aws_permissions_report(project.id, session)
        assert changed["scope_changed_since_validation"] is True
        assert changed["counts"]["PASSED"] == 1  # historical evidence stays intact
        historic = main.get_migration_project_aws_permission_report_run(
            project.id, report["report_run_id"], session)
        assert historic["scope_fingerprint"] == fingerprint
        assert "scope_changed_since_validation" not in historic


def test_permission_report_invalidated_when_aws_connection_is_archived():
    import app.main as main

    engine = create_engine('sqlite+pysqlite:///:memory:')
    Base.metadata.create_all(engine)
    with sessionmaker(bind=engine)() as session:
        project = MigrationProject(name='archived-connection-scope')
        source = Source(name='archived-connection-source', s3_bucket='initial-bucket',
                        aws_region='us-east-1', destination_bucket='oci-bucket',
                        migration_project=project)
        _align_test_source(source)
        session.add(source)
        session.flush()
        fingerprint = main.project_aws_permission_scope_fingerprint(session, project)
        report = {'project_id': project.id, 'ready': True, 'connections': [], 'sources': [],
                  'scope_fingerprint': fingerprint, 'counts': {'PASSED': 1}}
        main.persist_project_aws_permission_report(session, report)
        session.commit()
        assert main.get_migration_project_aws_permissions_report(project.id, session)['ready'] is True
        source.aws_connection.archived_at = main.utcnow()
        session.commit()
        changed = main.get_migration_project_aws_permissions_report(project.id, session)
        assert changed['scope_changed_since_validation'] is True
        assert changed['ready'] is False
        assert changed['counts']['PASSED'] == 1


@pytest.mark.parametrize('field', ['active', 'control_bucket', 's3_endpoint_url', 'aws_bucket_region'])
def test_permission_scope_fingerprint_tracks_regional_route_changes(field):
    import app.main as main

    engine = create_engine('sqlite+pysqlite:///:memory:')
    Base.metadata.create_all(engine)
    with sessionmaker(bind=engine)() as session:
        project = MigrationProject(name=f'regional-scope-{field}')
        source = Source(name=f'regional-source-{field}', s3_bucket='initial-bucket',
                        aws_region='us-east-1', destination_bucket='oci-bucket',
                        migration_project=project)
        _align_test_source(source)
        session.add(source)
        session.commit()
        before = main.project_aws_permission_scope_fingerprint(session, project)
        if field == 'aws_bucket_region':
            source.aws_bucket_region = 'sa-east-1'
        else:
            setattr(source.aws_connection_region, field, {
                'active': False, 'control_bucket': 'new-control-bucket',
                's3_endpoint_url': 'https://s3.example.invalid',
            }[field])
        session.commit()
        assert main.project_aws_permission_scope_fingerprint(session, project) != before


def test_batch_certification_summary_exposes_selected_object_and_latest_attempt():
    import app.main as main

    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    with sessionmaker(bind=engine)() as session:
        source = Source(name="batch-summary-source", s3_bucket="archive-bucket",
                        aws_region="us-east-1", destination_bucket="oci-bucket")
        session.add(source)
        session.flush()
        wave = Wave(source_id=source.id, name="batch-certification", max_bytes=25,
                    restore_days=3, restore_tier="BULK", status="RESTORE_REQUESTED",
                    planner_mode="PERMISSION_OPERATIONAL")
        session.add(wave)
        session.flush()
        obj = ObjectRecord(source_id=source.id, wave_id=wave.id,
                           object_key="archive/sample.dat", size_bytes=25,
                           storage_class="INTELLIGENT_TIERING", archive_status="ARCHIVE_ACCESS")
        session.add(obj)
        session.add(RestoreAttempt(wave_id=wave.id, aws_region="us-east-1", job_id="batch-job-123",
                                   job_status="Complete", manifest_key="manifest.csv",
                                   report_manifest_key="report.csv"))
        session.flush()

        summary = main.permission_certification_wave_summary(session, wave)
        assert summary["object_id"] == obj.id
        assert summary["object_key"] == "archive/sample.dat"
        assert summary["storage_class"] == "INTELLIGENT_TIERING"
        assert summary["retention_applies"] is False
        assert summary["restore_tier"] == "BULK"
        assert summary["restore_days"] == 3
        assert summary["batch_job_id"] == "batch-job-123"
        assert summary["batch_job_status"] == "Complete"
        assert summary["batch_report_key"] == "report.csv"


def test_permission_report_refreshes_live_batch_wave_details_on_read():
    import app.main as main

    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    with sessionmaker(bind=engine)() as session:
        project = MigrationProject(name="live-certification")
        connection = AwsConnection(label="live-certification-connection", secret_ocid="ocid1.vaultsecret.fake",
                                   aws_account_id="123456789012", default_region="us-east-1",
                                   control_bucket="raijin-control")
        session.add_all([project, connection])
        session.flush()
        source = Source(name="live-certification-source", s3_bucket="archive-bucket",
                        aws_region="us-east-1", destination_bucket="oci-bucket",
                        migration_project_id=project.id, aws_connection_id=connection.id)
        session.add(source)
        session.flush()
        wave = Wave(source_id=source.id, name="aws-connection-1-batch-permission-certification",
                    max_bytes=32, restore_days=3, restore_tier="BULK",
                    status="BATCH_IN_PROGRESS", planner_mode="PERMISSION_OPERATIONAL")
        session.add(wave)
        session.flush()
        session.add(ObjectRecord(source_id=source.id, wave_id=wave.id, object_key="archive/data.dat",
                                 size_bytes=32, storage_class="GLACIER"))
        main.persist_project_aws_permission_report(session, {
            "project_id": project.id, "connections": [{"connection_id": connection.id,
                                                         "connection_label": connection.label,
                                                         "source_ids": [source.id], "checks": [{
                                                             "method": "BATCH_COMPLETION_REPORT", "status": "PASSED",
                                                             "resource": f"wave #{wave.id}",
                                                             "validated_at": "2026-12-16T00:00:00Z"}]}],
            "scope_fingerprint": main.project_aws_permission_scope_fingerprint(session, project),
            "sources": [], "counts": {"PASSED": 0, "FAILED": 0},
        })
        session.commit()

        opened = main.get_migration_project_aws_permissions_report(project.id, session)
        certification = opened["connections"][0]["restore_test"]
        assert certification["existing_wave_id"] == wave.id
        assert certification["object_key"] == "archive/data.dat"
        assert certification["storage_class"] == "GLACIER"
        assert certification["restore_days"] == 3
        assert certification["status"] == "BATCH_IN_PROGRESS"
        assert opened["connections"][0]["checks"][0]["status"] == "UNKNOWN"
        assert opened["counts"]["PASSED"] == 0
        assert opened["counts"]["UNKNOWN"] == 4  # Evidência anterior e três verificações individuais.


def test_destination_validation_adopts_matching_external_copy_without_raijin_metadata(monkeypatch):
    """A rclone copy can be controlled without being mislabeled as Raijin work."""
    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    session = sessionmaker(bind=engine)()
    source = Source(name="external-copy", s3_bucket="source-bucket", aws_region="us-east-1",
                    destination_bucket="destination-bucket", status="DISCOVERED")
    session.add(source)
    session.flush()
    obj = ObjectRecord(source_id=source.id, object_key="already-there.dat",
                       destination_object_key="already-there.dat", size_bytes=42,
                       etag="aws-etag", state=ObjectState.DISCOVERED)
    session.add(obj)
    session.commit()

    class Client:
        def list_objects(self, *_args, **_kwargs):
            item = SimpleNamespace(name="already-there.dat", size=42)
            return SimpleNamespace(data=SimpleNamespace(objects=[item], next_start_with=None))

        def head_object(self, *_args, **_kwargs):
            raise AssertionError("external adoption must not require Raijin provenance metadata")

    fake_oci = SimpleNamespace(auth=SimpleNamespace(signers=SimpleNamespace(
        InstancePrincipalsSecurityTokenSigner=lambda: object()
    )))
    monkeypatch.setitem(__import__("sys").modules, "oci", fake_oci)
    monkeypatch.setattr("app.main.read_oci_runtime_config", lambda: object())
    monkeypatch.setattr("app.main.oci_object_storage_client", lambda *_args, **_kwargs: Client())
    monkeypatch.setattr("app.main.resolve_object_storage_namespace", lambda *_args, **_kwargs: ("namespace", "tenancy"))

    result = validate_destination(source.id, session)
    session.refresh(obj)
    assert result["status"] == "VALID"
    assert result["adopted"] == 1
    assert result["found_bytes"] == 42
    assert result["missing_bytes"] == 0
    assert result["size_mismatch_bytes"] == 0
    assert obj.state == ObjectState.PRESENT_IN_DESTINATION
    assert obj.delivery_integrity_status == "OCI_PREEXISTING"
    assert destination_is_adoptable_external_copy(obj)
    assert not destination_requires_raijin_provenance(obj)
    summary = source_summary(source.id, session)
    assert summary["migration_status"] == "COMPLETED"
    assert summary["object_states"][ObjectState.PRESENT_IN_DESTINATION] == 1
    assert summary["destination_validation"]["found_objects"] == 1
    assert summary["destination_validation"]["found_bytes"] == 42
    import app.main as main
    def read_inventory(**filters):
        return main.list_inventory(source.id, request=SimpleNamespace(headers={}), response=Response(),
                                   after_key="", after_id=0, search="", session=session, **filters)

    inventory = read_inventory()
    assert inventory["items"][0]["oci_status"] == "MATCHED"
    assert inventory["items"][0]["oci_size_bytes"] == 42
    assert inventory["items"][0]["oci_validated_at"] is not None
    assert read_inventory(oci_status="MATCHED")["total"] == 1
    assert read_inventory(oci_status="UNKNOWN")["total"] == 0
    source.discovery_requested_at = datetime.now(timezone.utc) + timedelta(seconds=1)
    session.commit()
    stale = read_inventory()
    assert stale["items"][0]["oci_status"] == "UNKNOWN"
    assert read_inventory(oci_status="MATCHED")["total"] == 0
    session.close()


def test_destination_validation_keeps_raijin_provenance_requirement_after_wave_assignment():
    obj = type("Object", (), {
        "wave_id": 10, "transferred_at": None, "delivery_integrity_status": None,
        "state": ObjectState.WAVE_ASSIGNED,
    })()
    assert destination_requires_raijin_provenance(obj)
    assert not destination_is_adoptable_external_copy(obj)


def test_reprocessed_source_revision_invalidates_previous_oci_observation():
    import app.main as main

    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    with sessionmaker(bind=engine)() as session:
        now = datetime.now(timezone.utc)
        source = Source(name="changed", s3_bucket="source", aws_region="us-east-1",
                        destination_bucket="destination", status="DISCOVERED",
                        destination_validation_status="VALID", destination_validation_at=now,
                        destination_observation_at=now)
        session.add(source)
        session.flush()
        prior = ObjectRecord(source_id=source.id, object_key="changed.bin",
                             destination_object_key="changed.bin", size_bytes=3,
                             state=ObjectState.VERIFIED, is_current_revision=True)
        session.add(prior)
        session.add(DiscoveryChange(source_id=source.id, object_key="changed.bin",
                                    change_type="MODIFIED", previous_size_bytes=3,
                                    current_size_bytes=4, detected_at=now - timedelta(seconds=1)))
        session.commit()

        result = main.reprocess_modified_discovery_objects(source.id, session=session)
        assert result["created"] == 1
        assert source.destination_validation_status == "STALE"
        assert source.destination_observation_at is None
        assert source.destination_validation_at.replace(tzinfo=timezone.utc) == now
        inventory = main.list_inventory(source.id, request=SimpleNamespace(headers={}), response=Response(),
                                        after_key="", after_id=0, search="", session=session)
        assert inventory["total"] == 1
        assert inventory["items"][0]["size_bytes"] == 4
        assert inventory["items"][0]["oci_status"] == "UNKNOWN"


def test_destination_validation_does_not_claim_provenance_mismatch_when_head_fails(monkeypatch):
    import app.main as main

    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    with sessionmaker(bind=engine)() as session:
        source = Source(name="head-error", s3_bucket="source", aws_region="us-east-1",
                        destination_bucket="destination", status="DISCOVERED")
        session.add(source)
        session.flush()
        session.add(ObjectRecord(source_id=source.id, object_key="managed.bin",
                                 destination_object_key="managed.bin", size_bytes=3,
                                 state=ObjectState.VERIFIED, is_current_revision=True))
        session.commit()

        class Client:
            def list_objects(self, *_args, **_kwargs):
                return SimpleNamespace(data=SimpleNamespace(
                    objects=[SimpleNamespace(name="managed.bin", size=3)], next_start_with=None))

            def head_object(self, *_args, **_kwargs):
                raise RuntimeError("secret service detail must not reach the operator")

        fake_oci = SimpleNamespace(auth=SimpleNamespace(signers=SimpleNamespace(
            InstancePrincipalsSecurityTokenSigner=lambda: object()
        )))
        monkeypatch.setitem(__import__("sys").modules, "oci", fake_oci)
        monkeypatch.setattr("app.main.read_oci_runtime_config", lambda: object())
        monkeypatch.setattr("app.main.oci_object_storage_client", lambda *_args, **_kwargs: Client())
        monkeypatch.setattr("app.main.resolve_object_storage_namespace", lambda *_args, **_kwargs: ("namespace", "tenancy"))

        with pytest.raises(HTTPException) as failed:
            validate_destination(source.id, session)
        assert failed.value.status_code == 502
        assert "provenance read failed: RuntimeError" in failed.value.detail
        assert "secret service detail" not in failed.value.detail
        assert source.destination_validation_status == "FAILED"
        assert source.destination_observation_at is None
        inventory = main.list_inventory(source.id, request=SimpleNamespace(headers={}), response=Response(),
                                        after_key="", after_id=0, search="", session=session)
        assert inventory["items"][0]["oci_status"] == "UNKNOWN"


def test_destination_validation_persists_aws_oci_volume_comparison(monkeypatch):
    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    session = sessionmaker(bind=engine)()
    source = Source(name="comparison", s3_bucket="source", aws_region="us-east-1",
                    destination_bucket="destination", status="DISCOVERED")
    session.add(source); session.flush()
    session.add_all([
        ObjectRecord(source_id=source.id, object_key="missing", destination_object_key="missing", size_bytes=100),
        ObjectRecord(source_id=source.id, object_key="different", destination_object_key="different", size_bytes=200),
    ])
    session.commit()

    class Client:
        def list_objects(self, *_args, **_kwargs):
            return SimpleNamespace(data=SimpleNamespace(
                objects=[SimpleNamespace(name="different", size=170)], next_start_with=None
            ))

    fake_oci = SimpleNamespace(auth=SimpleNamespace(signers=SimpleNamespace(
        InstancePrincipalsSecurityTokenSigner=lambda: object()
    )))
    monkeypatch.setitem(__import__("sys").modules, "oci", fake_oci)
    monkeypatch.setattr("app.main.read_oci_runtime_config", lambda: object())
    monkeypatch.setattr("app.main.oci_object_storage_client", lambda *_args, **_kwargs: Client())
    monkeypatch.setattr("app.main.resolve_object_storage_namespace", lambda *_args, **_kwargs: ("namespace", "tenancy"))

    result = validate_destination(source.id, session)
    summary = source_summary(source.id, session)

    assert result["status"] == "DIFFERENT"
    assert result["found"] == 1 and result["found_bytes"] == 170
    assert result["missing"] == 1 and result["missing_bytes"] == 100
    assert result["size_mismatches"] == 1 and result["size_mismatch_bytes"] == 30
    assert summary["destination_validation"]["found_objects"] == 1
    assert summary["destination_validation"]["missing_bytes"] == 100
    import app.main as main
    def read_inventory(**filters):
        return main.list_inventory(source.id, request=SimpleNamespace(headers={}), response=Response(),
                                   after_key="", after_id=0, search="", session=session, **filters)

    inventory = read_inventory()
    by_key = {item["key"]: item for item in inventory["items"]}
    assert by_key["missing"]["oci_status"] == "MISSING"
    assert by_key["missing"]["oci_size_bytes"] is None
    assert by_key["different"]["oci_status"] == "SIZE_MISMATCH"
    assert by_key["different"]["oci_size_bytes"] == 170
    for status, key in (("MISSING", "missing"), ("SIZE_MISMATCH", "different")):
        filtered = read_inventory(oci_status=status)
        assert [item["key"] for item in filtered["items"]] == [key]
    assert read_inventory(oci_status="MATCHED")["total"] == 0


def test_multipart_size_runtime_setting_has_safe_bounds():
    payload = {
        "max_throughput_mbps": 1000, "multipart_part_size_mib": 64,
        "default_wave_size_bytes": 1024, "default_restore_days": 7, "default_restore_tier": "BULK",
        "task_lease_seconds": 300,
    }
    assert RuntimeSettingsUpdate(**payload).multipart_part_size_mib == 64
    assert RuntimeSettingsUpdate(**payload).cost_estimation_enabled is False
    continuous = RuntimeSettingsUpdate(**payload)
    assert continuous.dynamic_restore_horizon_waves == 2
    with pytest.raises(ValidationError):
        RuntimeSettingsUpdate(**(payload | {"dynamic_restore_horizon_waves": 3}))
    assert (continuous.continuous_transfer_min_buffer_seconds,
            continuous.continuous_transfer_target_buffer_seconds,
            continuous.continuous_transfer_max_buffer_seconds) == (3 * 3600, 6 * 3600, 24 * 3600)
    assert (continuous.continuous_transfer_batch_max_objects,
            continuous.continuous_transfer_batch_max_bytes,
            continuous.continuous_transfer_critical_batch_max_objects,
            continuous.continuous_transfer_critical_batch_max_bytes,
            continuous.continuous_transfer_critical_priority) == (100, 1024**3, 20, 256 * 1024**2, 90)
    with pytest.raises(ValidationError):
        RuntimeSettingsUpdate(**(payload | {"retired_mode_enabled": False}))
    with pytest.raises(ValidationError):
        RuntimeSettingsUpdate(**(payload | {"multipart_part_size_mib": 15}))
    with pytest.raises(ValidationError):
        RuntimeSettingsUpdate(**(payload | {"multipart_part_size_mib": 513}))
    with pytest.raises(ValidationError):
        RuntimeSettingsUpdate(**(payload | {"restore_forecast_bulk_complete_seconds": 36 * 3600}))
    with pytest.raises(ValidationError):
        RuntimeSettingsUpdate(**(payload | {"continuous_transfer_min_marginal_gain_mbps": 5.5}))


def test_dynamic_wave_contract_keeps_prediction_and_scheduling_durable():
    assert {"planned_transfer_seconds"} <= set(ObjectRecord.__table__.columns.keys())
    from app.main import DynamicPipelineRun, Wave, RuntimeSettings
    assert {"planner_mode", "pipeline_run_id", "predicted_transfer_seconds", "prediction_samples", "planned_restore_at", "restore_submission_deadline_at", "planned_transfer_start_at"} <= set(Wave.__table__.columns.keys())
    assert {"source_id", "planner_version", "status", "target_max_bytes", "transfer_strategy", "restore_horizon_waves", "completed_at"} <= set(DynamicPipelineRun.__table__.columns.keys())
    assert {"dynamic_wave_target_seconds", "dynamic_wave_max_objects", "dynamic_restore_safety_seconds", "dynamic_restore_horizon_waves", "dynamic_restore_max_slots", "continuous_transfer_min_buffer_seconds", "continuous_transfer_target_buffer_seconds", "continuous_transfer_max_buffer_seconds", "continuous_transfer_batch_max_objects", "continuous_transfer_batch_max_bytes", "continuous_transfer_critical_batch_max_objects", "continuous_transfer_critical_batch_max_bytes", "continuous_transfer_critical_priority"} <= set(RuntimeSettings.__table__.columns.keys())
    payload = DynamicWaveCreate(restore_days=3, restore_tier="BULK")
    assert payload.restore_days == 3
    assert automatic_dynamic_duration_limit(1) == (16 * 3600, 8 * 3600)
    assert automatic_dynamic_duration_limit(2) == (36 * 3600, 12 * 3600)


def test_dynamic_pipeline_wave_size_limit_is_previewed_and_persisted():
    import app.main as main

    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    with sessionmaker(bind=engine)() as session:
        source = Source(name="size-capped", s3_bucket="size-capped", aws_region="us-east-1",
                        destination_bucket="destination")
        _align_test_source(source)
        session.add_all([source, RuntimeSettings(id=1)])
        session.flush()
        session.add_all(ObjectRecord(source_id=source.id, object_key=f"key-{index}",
                                     size_bytes=6, state=ObjectState.DISCOVERED)
                        for index in range(3))
        session.commit()

        preview = main.preview_dynamic_waves(source.id, prefix="", restore_days=7,
                                             restore_tier="BULK", max_bytes=10,
                                             storage_class="", session=session)
        assert preview["wave_max_bytes"] == 10
        assert preview["estimated_waves"] == 3
        response = create_dynamic_waves(source.id, DynamicWaveCreate(
            restore_days=7, restore_tier="BULK", max_bytes=10), session)
        run = session.get(DynamicPipelineRun, response["pipeline_run_id"])
        assert run.target_max_bytes == 10
        assert len(materialize_dynamic_pipeline_horizon(session, session.get(RuntimeSettings, 1), run)) == 2
        assert session.scalar(select(func.count(ObjectRecord.id)).where(
            ObjectRecord.source_id == source.id,
            ObjectRecord.state == ObjectState.DISCOVERED)) == 1
    with pytest.raises(ValidationError):
        DynamicWaveCreate(restore_days=7, restore_tier="BULK", max_bytes=10 * 1024**4 + 1)


def test_dynamic_pipeline_can_materialize_one_wave_per_transaction():
    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    with sessionmaker(bind=engine)() as session:
        source = Source(name="chunked-pipeline", s3_bucket="chunked-pipeline",
                        aws_region="us-east-1", destination_bucket="destination")
        _align_test_source(source)
        settings = RuntimeSettings(id=1)
        session.add_all([source, settings])
        session.flush()
        session.add_all(ObjectRecord(source_id=source.id, object_key=f"key-{index}",
                                     size_bytes=6, state=ObjectState.DISCOVERED)
                        for index in range(3))
        session.commit()
        result = create_dynamic_waves(source.id, DynamicWaveCreate(
            restore_days=7, restore_tier="BULK", max_bytes=10), session)
        run = session.get(DynamicPipelineRun, result["pipeline_run_id"])
        first = materialize_dynamic_pipeline_horizon(session, settings, run, max_new_waves=1)
        assert len(first) == 1
        session.commit()
        assert session.scalar(select(func.count(Wave.id)).where(Wave.pipeline_run_id == run.id)) == 1
        second = materialize_dynamic_pipeline_horizon(session, settings, run, max_new_waves=1)
        assert len(second) == 1
        session.commit()
        assert session.scalar(select(func.count(Wave.id)).where(Wave.pipeline_run_id == run.id)) == 2


def test_continuous_lane_history_is_aggregate_and_never_exceeds_link_cap():
    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine)
    started = datetime(2026, 8, 25, 12, 0, tzinfo=timezone.utc)
    with Session() as session:
        source = Source(id=950, name="lane-cap", s3_bucket="source", aws_region="us-east-1", destination_bucket="destination")
        wave = Wave(id=951, source_id=source.id, name="done", max_bytes=1, restore_days=1,
                    restore_tier="BULK", status="COMPLETED")
        obj = ObjectRecord(id=952, source_id=source.id, wave_id=wave.id, object_key="done.bin",
                           size_bytes=20 * 1024**4, state=ObjectState.TRANSFERRED)
        session.add_all([source, wave, obj]); session.flush()
        item = TransferQueueItem(id=953, source_id=source.id, wave_id=wave.id, object_id=obj.id,
                                 size_bytes=obj.size_bytes, state=TransferQueueState.TRANSFERRED)
        session.add(item); session.flush()
        # This deliberately represents historic malformed CONTROL evidence:
        # 20 TiB looked like three hours.  It must not teach the planner that
        # it may exceed its 1.1 Gbps physical contract.
        session.add(TransferLaneSegment(source_id=source.id, wave_id=wave.id, queue_item_id=item.id,
                                        started_at=started, completed_at=started + timedelta(hours=3),
                                        bytes_transferred=obj.size_bytes))
        session.flush()
        profile = continuous_lane_capacity_profile(session, source.id, 1100)
        assert profile["samples"] == 1
        assert profile["p25_mbps"] > 1100
        assert profile["effective_mbps"] == 1100


def test_continuous_lane_capacity_keeps_overlapping_waves_in_one_window():
    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine)
    started = datetime(2026, 8, 25, 12, 0, tzinfo=timezone.utc)
    with Session() as session:
        source = Source(name="shared-lane", s3_bucket="source", aws_region="us-east-1", destination_bucket="destination")
        first = Wave(source_id=1, name="one", max_bytes=1, restore_days=1, restore_tier="BULK")
        second = Wave(source_id=1, name="two", max_bytes=1, restore_days=1, restore_tier="BULK")
        session.add(source); session.flush()
        first.source_id = second.source_id = source.id
        session.add_all([first, second]); session.flush()
        objects = [
            ObjectRecord(source_id=source.id, wave_id=first.id, object_key="one", size_bytes=125_000_000, state=ObjectState.TRANSFERRED),
            ObjectRecord(source_id=source.id, wave_id=second.id, object_key="two", size_bytes=125_000_000, state=ObjectState.TRANSFERRED),
        ]
        session.add_all(objects); session.flush()
        items = [
            TransferQueueItem(source_id=source.id, wave_id=first.id, object_id=objects[0].id, size_bytes=objects[0].size_bytes, state=TransferQueueState.TRANSFERRED),
            TransferQueueItem(source_id=source.id, wave_id=second.id, object_id=objects[1].id, size_bytes=objects[1].size_bytes, state=TransferQueueState.TRANSFERRED),
        ]
        session.add_all(items); session.flush()
        session.add_all([
            TransferLaneSegment(source_id=source.id, wave_id=first.id, queue_item_id=items[0].id,
                                started_at=started, completed_at=started + timedelta(seconds=10), bytes_transferred=125_000_000),
            TransferLaneSegment(source_id=source.id, wave_id=second.id, queue_item_id=items[1].id,
                                started_at=started, completed_at=started + timedelta(seconds=10), bytes_transferred=125_000_000),
        ])
        session.flush()
        # A live heartbeat is intentionally volatile and must not replace the
        # durable aggregate-lane measurement used by the planner.
        session.add(ObjectRecord(
            source_id=source.id, object_key="active", size_bytes=1,
            state=ObjectState.TRANSFERRING, transfer_rate_mbps=900,
            transfer_progress_at=datetime.now(timezone.utc),
        ))
        session.flush()
        profile = continuous_lane_capacity_profile(session, source.id, 1100)
    # 250 MB crossed the source-wide lane in ten seconds: 200 Mbps.  It must
    # not become two independent 100 Mbps samples merely because two waves
    # supplied the files concurrently.
    assert profile["samples"] == 1
    assert profile["p25_mbps"] == 200
    assert profile["basis"] == "DURABLE_LANE_HISTORY"


def test_source_report_separates_exclusive_service_from_shared_calendar_time():
    import app.main as main

    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine)
    started = datetime(2026, 9, 23, 10, 0, tzinfo=timezone.utc)
    with Session() as session:
        source = Source(name="report-timing", s3_bucket="source", aws_region="us-east-1",
                        destination_bucket="destination")
        wave = Wave(source=source, name="shared", max_bytes=100, restore_days=7,
                    restore_tier="BULK", status="COMPLETED",
                    predicted_transfer_seconds=3600)
        obj = ObjectRecord(source=source, wave=wave, object_key="payload", size_bytes=100,
                           state=ObjectState.TRANSFERRED)
        session.add_all([source, wave, obj]); session.flush()
        item = TransferQueueItem(source_id=source.id, wave_id=wave.id, object_id=obj.id,
                                 size_bytes=100, state=TransferQueueState.TRANSFERRED)
        session.add(item); session.flush()
        session.add(TransferLaneSegment(
            source_id=source.id, wave_id=wave.id, queue_item_id=item.id,
            started_at=started, completed_at=started + timedelta(hours=2),
            bytes_transferred=100,
        ))
        session.flush()
        result = main.source_report(source.id, session)

    evidence = result["waves"][0]
    assert evidence["predicted_transfer_service_seconds"] == 3600
    assert evidence["transfer_calendar_elapsed_seconds"] == 7200
    assert evidence["transfer_forecast_basis"] == "EXCLUSIVE_LANE_SERVICE"


def test_autoscaler_operational_ceiling_requires_abundant_near_link_evidence():
    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine)
    reference = datetime(2026, 9, 24, 12, 0, tzinfo=timezone.utc)
    with Session() as session:
        source = Source(name="ceiling-history", s3_bucket="source", aws_region="us-east-1",
                        destination_bucket="destination")
        session.add(source); session.flush()
        session.add_all([
            TransferLaneMeasurement(
                source_id=source.id,
                observed_at=reference - timedelta(seconds=20 * index),
                aggregate_mbps=1050 + index % 12,
                active_workers=8,
            )
            for index in range(real_worker.LANE_EFFECTIVE_CEILING_MIN_SAMPLES)
        ])
        session.flush()
        ceiling, samples = real_worker._continuous_operational_ceiling_mbps(
            session, source.id, 1100, now=reference
        )
        assert samples == real_worker.LANE_EFFECTIVE_CEILING_MIN_SAMPLES
        assert 1059 <= ceiling <= 1061

        session.query(TransferLaneMeasurement).delete()
        session.add_all([
            TransferLaneMeasurement(
                source_id=source.id,
                observed_at=reference - timedelta(seconds=20 * index),
                aggregate_mbps=700,
                active_workers=5,
            )
            for index in range(real_worker.LANE_EFFECTIVE_CEILING_MIN_SAMPLES)
        ])
        session.flush()
        ceiling, _samples = real_worker._continuous_operational_ceiling_mbps(
            session, source.id, 1100, now=reference
        )
        assert ceiling == 1100


def test_active_lane_snapshot_is_not_durable_restore_scaling_evidence():
    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine)
    with Session() as session:
        source = Source(name="live-only", s3_bucket="source", aws_region="us-east-1",
                        destination_bucket="destination")
        session.add(source); session.flush()
        session.add(ObjectRecord(
            source_id=source.id, object_key="active", size_bytes=1,
            state=ObjectState.TRANSFERRING, transfer_rate_mbps=975,
            transfer_progress_at=datetime.now(timezone.utc),
        ))
        session.flush()
        profile = continuous_lane_capacity_profile(session, source.id, 1100)
    assert profile["basis"] == "ACTIVE_SNAPSHOT"
    assert profile["effective_mbps"] == 975
    assert profile["samples"] == 0


def test_reforecast_uses_sustained_degraded_lane_without_changing_capacity_model(monkeypatch):
    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine)
    reference = datetime(2026, 9, 17, 15, 0, tzinfo=timezone.utc)
    with Session() as session:
        source = Source(name="forecast-degraded", s3_bucket="source", aws_region="us-east-1",
                        destination_bucket="destination")
        session.add(source); session.flush()
        session.add_all([
            TransferLaneMeasurement(source_id=source.id, aggregate_mbps=rate,
                                    observed_at=reference - timedelta(minutes=offset))
            for offset, rate in (
                (1, 420), (2, 400), (3, 390),       # current 10-minute window
                (11, 410), (12, 405), (13, 395),    # independent prior window
            )
        ])
        session.flush()
        monkeypatch.setattr("app.main.continuous_lane_capacity_profile", lambda *_args: {
            "samples": 1, "p25_mbps": 950, "effective_mbps": 950,
            "basis": "DURABLE_LANE_HISTORY",
        })
        profile = continuous_lane_forecast_profile(session, source.id, 1100, now=reference)

    assert profile["basis"] == "SUSTAINED_DEGRADED_LANE"
    assert profile["durable_effective_mbps"] == 950
    assert profile["effective_mbps"] == 390
    # The change is contained to the forecast helper; the autoscaler keeps
    # using continuous_lane_capacity_profile in this release.
    assert continuous_lane_capacity_profile is not continuous_lane_forecast_profile


def test_reforecast_ignores_one_short_degraded_lane_window(monkeypatch):
    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine)
    reference = datetime(2026, 9, 17, 15, 0, tzinfo=timezone.utc)
    with Session() as session:
        source = Source(name="forecast-short-dip", s3_bucket="source", aws_region="us-east-1",
                        destination_bucket="destination")
        session.add(source); session.flush()
        session.add_all([
            TransferLaneMeasurement(source_id=source.id, aggregate_mbps=rate,
                                    observed_at=reference - timedelta(minutes=offset))
            for offset, rate in ((1, 260), (2, 255), (3, 250))
        ])
        session.flush()
        monkeypatch.setattr("app.main.continuous_lane_capacity_profile", lambda *_args: {
            "samples": 1, "p25_mbps": 970, "effective_mbps": 970,
            "basis": "DURABLE_LANE_HISTORY",
        })
        profile = continuous_lane_forecast_profile(session, source.id, 1100, now=reference)

    assert profile["basis"] == "DURABLE_LANE_HISTORY"
    assert profile["effective_mbps"] == 970


def test_reforecast_ignores_repeated_dispatch_rate_without_a_new_measurement(monkeypatch):
    """A carried UI rate is not a second independent byte-delta window."""
    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine)
    reference = datetime(2026, 9, 17, 15, 0, tzinfo=timezone.utc)
    with Session() as session:
        source = Source(name="forecast-repeated-rate", s3_bucket="source", aws_region="us-east-1",
                        destination_bucket="destination")
        session.add(source); session.flush()
        session.add_all([
            # These were rendered/recorded in dispatch decisions, but did not
            # represent a newly completed aggregate measurement window.
            TransferDispatchBatch(source_id=source.id, observed_lane_mbps=400,
                                  started_at=reference - timedelta(minutes=offset))
            for offset in (1, 2, 3, 11, 12, 13)
        ])
        session.flush()
        monkeypatch.setattr("app.main.continuous_lane_capacity_profile", lambda *_args: {
            "samples": 1, "p25_mbps": 970, "effective_mbps": 970,
            "basis": "DURABLE_LANE_HISTORY",
        })
        profile = continuous_lane_forecast_profile(session, source.id, 1100, now=reference)

    assert profile["basis"] == "DURABLE_LANE_HISTORY"
    assert profile["effective_mbps"] == 970


def test_permanent_task_failure_incident_aggregates_identical_burst():
    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine)
    with Session() as session:
        source = Source(name="incident-source", s3_bucket="source", aws_region="us-east-1",
                        destination_bucket="destination")
        session.add(source); session.flush()
        wave = Wave(source_id=source.id, name="incident-wave", max_bytes=1,
                    restore_days=1, restore_tier="BULK", status="TRANSFERRING")
        session.add(wave); session.flush()
        first = Task(wave_id=wave.id, kind="TRANSFER_CONTINUOUS", state=TaskState.RUNNING)
        second = Task(wave_id=wave.id, kind="TRANSFER_CONTINUOUS", state=TaskState.RUNNING)
        session.add_all([first, second]); session.commit()

        error = "SSLError: SSL validation failed for https://sts.example.internal/"
        real_worker.fail_permanently(session, first, error)
        real_worker.fail_permanently(session, second, error)

        incidents = list(session.scalars(select(Event).where(
            Event.wave_id == wave.id, Event.kind == "TASK_FAILED_PERMANENTLY"
        )))
        assert len(incidents) == 1
        assert "repeated 2 task failures" in incidents[0].message
        assert first.state == second.state == TaskState.FAILED
        assert first.failure_count == second.failure_count == 1


def test_retry_failure_counter_tracks_failures_not_claims_or_graceful_release():
    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    with sessionmaker(bind=engine)() as session:
        source = Source(name="retry-counter", s3_bucket="source", aws_region="us-east-1",
                        destination_bucket="destination")
        session.add(source)
        session.flush()
        wave = Wave(source_id=source.id, name="retry-counter", max_bytes=1,
                    restore_days=1, restore_tier="BULK")
        session.add(wave)
        session.flush()
        task = Task(wave_id=wave.id, kind="TRANSFER_CONTINUOUS", state=TaskState.RUNNING,
                    attempts=8)
        session.add(task)
        session.commit()

        real_worker.retry(session, task, "transient error", seconds=1)
        assert task.failure_count == 1
        assert task.attempts == 8
        real_worker.release_task_for_graceful_shutdown(session, task, "shutdown")
        assert task.failure_count == 1
        real_worker.retry(session, task, "another error", seconds=1)
        assert task.failure_count == 2


def test_dynamic_planner_uses_scalar_boundaries_and_assigns_every_object_once():
    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine)
    with Session() as session:
        source = Source(
            id=951,
            name="large-plan-contract",
            s3_bucket="source",
            aws_region="us-east-1",
            destination_bucket="destination",
            status="DISCOVERED",
        )
        _align_test_source(source)
        session.add(source)
        session.flush()
        session.add_all([
            ObjectRecord(
                id=960 + index,
                source_id=source.id,
                object_key=f"prefix/object-{index:04d}.bin",
                size_bytes=1024 + index,
                state=ObjectState.DISCOVERED,
            )
            for index in range(37)
        ])
        session.commit()

        plan = dynamic_wave_plan(
            session,
            source.id,
            max_bytes=10 * 1024**4,
            target_transfer_seconds=16 * 3600,
            max_objects=500_000,
        )
        assert sum(item["object_count"] for item in plan["waves"]) == 37
        assert all("objects" not in item for item in plan["waves"])

        response = create_dynamic_waves(
            source.id,
            DynamicWaveCreate(
                restore_days=1,
                restore_tier="BULK",
            ),
            session,
        )
        assert response["objects"] is None
        assert response["bytes"] is None
        assert response["waves"] == 0
        assert response["materialization"] == "SCHEDULED"
        assert session.scalar(select(ObjectRecord.id).where(
            ObjectRecord.source_id == source.id,
            ObjectRecord.wave_id.is_not(None),
        )) is None
        run = session.get(DynamicPipelineRun, response["pipeline_run_id"])
        assert run is not None
        materialize_dynamic_pipeline_horizon(session, session.get(RuntimeSettings, 1), run)
        assigned = list(session.execute(
            select(ObjectRecord.wave_id, ObjectRecord.state).where(
                ObjectRecord.source_id == source.id
            )
        ))
        assert len(assigned) == 37
        assert all(wave_id is not None and state == ObjectState.WAVE_ASSIGNED for wave_id, state in assigned)
        assert session.scalar(select(Wave).where(Wave.source_id == source.id)).planner_mode == "DYNAMIC"


def test_dynamic_flight_board_uses_local_planned_and_actual_wave_timing():
    source = Path("app/main.py").read_text(encoding="utf-8")
    frontend = Path("app/static/index.html").read_text(encoding="utf-8")
    assert '@app.get("/api/flight-board")' in source
    assert '@app.get("/api/flight-board/availability")' in source
    assert 'Wave.planner_mode == "DYNAMIC"' in source
    assert '"QUEUE"' in source and '"RESTORE"' in source and '"TRANSFER"' in source
    assert 'id="flight-board-button"' in frontend
    assert 'function showFlightBoard(sourceId=null)' in frontend
    assert 'onclick="showFlightBoard()"' in frontend
    assert "path:sourceId?`/api/flight-board?source_id=${sourceId}`:'/api/flight-board'" in frontend
    assert 'flight-board-legend' in frontend
    assert 'forecast_restore = phase("RESTORE", restore_end, expected_available_at, planned=True,' in source
    assert '"restore_window_started": True' in source
    assert '"restore_window_started_at": restore_start' in source
    assert 'timeline_start = min(submitted_points)' in source
    assert '#flight-board-modal .modal-panel{display:flex;flex-direction:column;width:min(1500px,calc(100vw - 2rem));max-height:calc(100vh - 2rem);overflow:hidden}' in frontend
    assert '.flight-board-chart{overflow:hidden;max-height:none}' in frontend
    assert '.flight-board-track{position:relative;height:20px;border-radius:4px;background:#0b1220;min-width:0}' in frontend
    assert '.flight-board-tick.last{left:auto!important;right:0;transform:none' in frontend
    assert '.flight-board-tick.last .flight-board-tick-label{left:auto;right:.25rem}' in frontend
    assert '@app.get("/api/sources/{source_id}/pipeline-history")' in source
    assert 'id="pipeline-history-card"' in frontend
    assert 'function loadPipelineHistory()' in frontend
    assert '"planned_lookahead": planned' in source
    assert 'lane_start = max(lane_start, restore_floor)' in source
    assert '"transfer_lane": {"enabled": True, "phases": transfer_lane_phases,' in source
    assert '"idle_breakdown": lane_idle' in source
    assert 'transfer_lane_phases.append({' in source
    assert 'Only the durable TransferLaneSegment records created at' in source
    assert 'transfer = phase("TRANSFER", transfer_start, transfer_end,' not in source


def test_flight_board_continuous_lane_uses_only_observed_transfer_segments():
    """Restore plans must never paint future transfer work in the shared lane."""
    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine)
    now = datetime.now(timezone.utc).replace(microsecond=0)
    with Session() as session:
        source = Source(name="lane-evidence", s3_bucket="source", aws_region="us-east-1", destination_bucket="destination")
        session.add(source); session.flush()
        observed = Wave(
            source_id=source.id, name="observed", max_bytes=1024, restore_days=1,
            restore_tier="BULK", planner_mode="DYNAMIC", status="TRANSFERRING",
            planned_restore_at=now - timedelta(hours=2), planned_transfer_start_at=now - timedelta(hours=1),
        )
        planned_only = Wave(
            source_id=source.id, name="planned-only", max_bytes=1024, restore_days=1,
            restore_tier="BULK", planner_mode="DYNAMIC", status="RESTORE_SCHEDULED",
            planned_restore_at=now + timedelta(hours=1), planned_transfer_start_at=now + timedelta(hours=49),
        )
        session.add_all([observed, planned_only]); session.flush()
        obj = ObjectRecord(source_id=source.id, wave_id=observed.id, object_key="observed.bin", size_bytes=1024, state=ObjectState.TRANSFERRING)
        session.add(obj); session.flush()
        item = TransferQueueItem(source_id=source.id, wave_id=observed.id, object_id=obj.id,
                                 size_bytes=1024, state=TransferQueueState.TRANSFERRED)
        session.add(item); session.flush()
        segment = TransferLaneSegment(
            source_id=source.id, wave_id=observed.id, queue_item_id=item.id,
            started_at=now - timedelta(minutes=7), completed_at=now - timedelta(minutes=2),
            bytes_transferred=1024, object_count=1,
        )
        second_object = ObjectRecord(source_id=source.id, wave_id=observed.id, object_key="overlap.bin", size_bytes=2048, state=ObjectState.TRANSFERRING)
        session.add(second_object); session.flush()
        second_item = TransferQueueItem(source_id=source.id, wave_id=observed.id, object_id=second_object.id,
                                        size_bytes=2048, state=TransferQueueState.TRANSFERRED)
        session.add(second_item); session.flush()
        overlapping_segment = TransferLaneSegment(
            source_id=source.id, wave_id=observed.id, queue_item_id=second_item.id,
            started_at=now - timedelta(minutes=6), completed_at=now - timedelta(minutes=1),
            bytes_transferred=2048, object_count=1,
        )
        session.add_all([segment, overlapping_segment]); session.commit()

        board = flight_board(source_id=source.id, run_id=None, session=session)

        lane = board["transfer_lane"]["phases"]
        assert len(lane) == 1
        assert lane[0]["wave_name"] == "observed"
        assert lane[0]["planned"] is False
        # Two Raijus overlap for four minutes.  The board must draw the
        # calendar window (six minutes), not add their ten worker-minutes.
        assert lane[0]["start_at"] == now - timedelta(minutes=7)
        assert lane[0]["end_at"] == now - timedelta(minutes=1)
        assert lane[0]["elapsed_seconds"] == 6 * 60
        assert lane[0]["time_basis"] == "WINDOW_UNION"
        by_name = {wave["wave_name"]: wave for wave in board["waves"]}
        assert not [phase for phase in by_name["planned-only"]["phases"] if phase["kind"] == "TRANSFER"]
        assert "transfer_elapsed_seconds" in by_name["observed"]
        assert "restore_elapsed_seconds" in by_name["observed"]


def test_flight_board_marks_unused_completed_restore_window_as_time_saved():
    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine)
    now = datetime.now(timezone.utc).replace(microsecond=0)
    with Session() as session:
        source = Source(name="early-restore", s3_bucket="source", aws_region="us-east-1",
                        destination_bucket="destination")
        session.add(source); session.flush()
        wave = Wave(source_id=source.id, name="finished-early", max_bytes=1024,
                    restore_days=1, restore_tier="BULK", planner_mode="DYNAMIC",
                    status="RESTORED", planned_restore_at=now)
        session.add(wave); session.flush()
        session.add(ObjectRecord(source_id=source.id, wave_id=wave.id, object_key="ready.bin",
                                 size_bytes=1024, state=ObjectState.RESTORED,
                                 restore_requested_at=now, restored_at=now + timedelta(hours=36)))
        session.commit()

        board = flight_board(source_id=source.id, run_id=None, session=session)

        saving = next(phase for phase in board["waves"][0]["phases"]
                      if phase["kind"] == "RESTORE_SAVING")
        assert saving["time_saved"] is True
        assert saving["planned"] is False
        assert saving["start_at"] == now + timedelta(hours=36)
        assert saving["end_at"] == now + timedelta(hours=48)
        assert saving["elapsed_seconds"] == 12 * 3600
        restore = next(phase for phase in board["waves"][0]["phases"] if phase["kind"] == "RESTORE")
        assert restore["continues_to_time_saved"] is True
        assert saving["continues_from_restore"] is True
        # Orange restore and green confirmed saving expose one compact
        # wave-level tooltip; their only difference is the hovered band.
        assert restore["wave_tooltip"]["restore"] == {
            "planned": False, "started": True, "percent": 100,
            "tier": "BULK", "reference_seconds": 48 * 3600,
            "elapsed_seconds": 36 * 3600, "available_objects": 1,
            "total_objects": 1, "completed": True,
            "reference_exceeded": False, "time_saved_seconds": 12 * 3600,
        }
        assert restore["wave_tooltip"]["transfer"] == {
            "percent": 0, "transferred_objects": 0, "total_objects": 1,
            "started": False, "completed": False,
            "nearest_pending_expiry_at": None,
        }
        assert restore["wave_tooltip"]["highlight"] == "período observado de restore."
        assert saving["wave_tooltip"]["restore"] == restore["wave_tooltip"]["restore"]
        assert saving["wave_tooltip"]["transfer"] == restore["wave_tooltip"]["transfer"]
        assert saving["wave_tooltip"]["highlight"] == "tempo economizado confirmado após o restore."


def test_flight_board_does_not_mark_partial_restore_as_complete_or_time_saved():
    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine)
    now = datetime.now(timezone.utc).replace(microsecond=0)
    with Session() as session:
        source = Source(name="partial-restore", s3_bucket="source", aws_region="us-east-1",
                        destination_bucket="destination")
        session.add(source); session.flush()
        wave = Wave(source_id=source.id, name="still-restoring", max_bytes=2048,
                    restore_days=1, restore_tier="BULK", planner_mode="DYNAMIC",
                    status="RESTORING", planned_restore_at=now)
        session.add(wave); session.flush()
        session.add_all([
            ObjectRecord(source_id=source.id, wave_id=wave.id, object_key="ready.bin",
                         size_bytes=1024, state=ObjectState.RESTORED,
                         restore_requested_at=now, restored_at=now + timedelta(hours=36)),
            ObjectRecord(source_id=source.id, wave_id=wave.id, object_key="pending.bin",
                         size_bytes=1024, state=ObjectState.RESTORING,
                         restore_requested_at=now),
        ])
        session.commit()

        result = flight_board(source_id=source.id, run_id=None, session=session)["waves"][0]

        assert result["status"] == "RESTORING"
        assert result["first_restore_available_at"] == now + timedelta(hours=36)
        assert result["restore_available_at"] is None
        assert not [phase for phase in result["phases"] if phase["kind"] == "RESTORE_SAVING"]


def test_flight_board_exposes_restore_and_transfer_progress_without_overloading_timeline_bar():
    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine)
    now = datetime.now(timezone.utc).replace(microsecond=0)
    with Session() as session:
        source = Source(name="combined-work-progress", s3_bucket="source", aws_region="us-east-1",
                        destination_bucket="destination")
        session.add(source); session.flush()
        wave = Wave(source_id=source.id, name="combined-progress", max_bytes=4096,
                    restore_days=1, restore_tier="BULK", planner_mode="DYNAMIC",
                    status="TRANSFERRING", planned_restore_at=now)
        session.add(wave); session.flush()
        objects = [
            ObjectRecord(
                source_id=source.id, wave_id=wave.id, object_key=f"object-{index}",
                size_bytes=1024, state=ObjectState.TRANSFERRED if index < 2 else ObjectState.RESTORED,
                restore_requested_at=now, restored_at=now + timedelta(hours=1),
                transfer_started_at=now + timedelta(hours=1, minutes=1) if index < 2 else None,
                transferred_at=now + timedelta(hours=1, minutes=2) if index < 2 else None,
            )
            for index in range(4)
        ]
        session.add_all(objects); session.commit()

        active = flight_board(source_id=source.id, run_id=None, session=session)["waves"][0]
        assert active["work_progress"] == {
            "percent": 75, "phase": "Transferindo", "label": "75% Transferindo",
            "restored_objects": 4, "transferred_objects": 2, "total_objects": 4,
        }
        assert "wave_progress" not in next(phase for phase in active["phases"] if phase["kind"] == "RESTORE")

        for item in objects[2:]:
            item.state = ObjectState.TRANSFERRED
            item.transfer_started_at = now + timedelta(hours=1, minutes=1)
            item.transferred_at = now + timedelta(hours=1, minutes=3)
        wave.status = "COMPLETED"
        session.commit()

        completed = flight_board(source_id=source.id, run_id=None, session=session)["waves"][0]
        assert completed["work_progress"]["label"] == "100% Concluído"
        assert "wave_progress" not in next(phase for phase in completed["phases"] if phase["kind"] == "RESTORE")


def test_flight_board_materializes_overdue_unsubmitted_restore_as_projection():
    """Eligibility is not execution, but the planning reference remains visible."""
    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine)
    now = datetime.now(timezone.utc).replace(microsecond=0)
    with Session() as session:
        source = Source(name="waiting-capacity", s3_bucket="source", aws_region="us-east-1",
                        destination_bucket="destination")
        session.add(source); session.flush()
        wave = Wave(source_id=source.id, name="eligible", max_bytes=1024,
                    restore_days=1, restore_tier="BULK", planner_mode="DYNAMIC",
                    status="RESTORE_SCHEDULED",
                    planned_restore_at=now - timedelta(hours=1),
                    planned_transfer_start_at=now + timedelta(hours=47))
        session.add(wave); session.commit()

        board = flight_board(source_id=source.id, run_id=None, session=session)

        result = board["waves"][0]
        assert result["started_at"] is None
        assert result["restore_requested_at"] is None
        assert result["restore_eligible_at"] == wave.planned_restore_at
        assert result["restore_waiting_for_capacity"] is True
        assert result["restore_hold_reason"] == "GOVERNANCE_PENDING"
        assert result["projected_restore_submission_at"] >= now
        assert result["expected_restore_available_at"] == result["projected_restore_submission_at"] + timedelta(hours=48)
        assert [phase["kind"] for phase in result["phases"]] == ["QUEUE", "RESTORE"]
        assert result["phases"][0]["planned"] is False
        assert result["phases"][1]["planned"] is True
        assert result["phases"][0]["end_at"] == result["phases"][1]["start_at"]
        assert result["phases"][1]["wave_tooltip"]["highlight"] == (
            "previsão de restore; ainda não submetida à AWS."
        )


def test_flight_board_projects_scheduled_wave_after_earliest_active_restore_slot():
    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine)
    now = datetime.now(timezone.utc).replace(microsecond=0)
    with Session() as session:
        session.add(RuntimeSettings(dynamic_restore_max_slots=2)); session.flush()
        source = Source(name="projected-slot", s3_bucket="source", aws_region="us-east-1",
                        destination_bucket="destination")
        session.add(source); session.flush()
        run = DynamicPipelineRun(source_id=source.id, status="RUNNING", restore_tier="BULK")
        session.add(run); session.flush()
        later = Wave(source_id=source.id, pipeline_run_id=run.id, name="active-later",
                     max_bytes=1024, restore_days=1, restore_tier="BULK",
                     planner_mode="DYNAMIC", status="RESTORING", created_at=now - timedelta(days=2))
        earlier = Wave(source_id=source.id, pipeline_run_id=run.id, name="active-earlier",
                       max_bytes=1024, restore_days=1, restore_tier="BULK",
                       planner_mode="DYNAMIC", status="RESTORING", created_at=now - timedelta(days=2))
        waiting = Wave(source_id=source.id, pipeline_run_id=run.id, name="waiting",
                       max_bytes=1024, restore_days=1, restore_tier="BULK",
                       planner_mode="DYNAMIC", status="RESTORE_SCHEDULED",
                       created_at=now - timedelta(hours=1), planned_restore_at=now - timedelta(hours=1))
        session.add_all([later, earlier, waiting]); session.flush()
        session.add_all([
            ObjectRecord(source_id=source.id, wave_id=later.id, object_key="later.bin",
                         size_bytes=1024, state=ObjectState.RESTORING,
                         restore_requested_at=now - timedelta(hours=2)),
            ObjectRecord(source_id=source.id, wave_id=earlier.id, object_key="earlier.bin",
                         size_bytes=1024, state=ObjectState.RESTORING,
                         restore_requested_at=now - timedelta(hours=4)),
        ])
        session.commit()

        result = next(item for item in flight_board(source_id=source.id, run_id=None, session=session)["waves"]
                      if item["wave_id"] == waiting.id)

        assert result["restore_projection_basis"] == "EARLIEST_ACTIVE_RESTORE_SLOT"
        assert result["projected_restore_submission_at"] == now + timedelta(hours=44)
        assert result["expected_restore_available_at"] == now + timedelta(hours=92)
        assert [phase["kind"] for phase in result["phases"]] == ["QUEUE", "QUEUE", "RESTORE"]
        historical_queue, future_queue, projected_restore = result["phases"]
        assert historical_queue["planned"] is False
        assert future_queue["planned"] is True
        assert projected_restore["planned"] is True
        assert historical_queue["start_at"] == now - timedelta(hours=1)
        assert historical_queue["end_at"] == future_queue["start_at"]
        assert future_queue["end_at"] == projected_restore["start_at"] == now + timedelta(hours=44)


def test_flight_board_projects_only_durable_ready_backlog_and_recovers_zero_width_segments():
    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine)
    now = datetime.now(timezone.utc).replace(microsecond=0)
    with Session() as session:
        session.add(RuntimeSettings(max_throughput_mbps=1000)); session.flush()
        source = Source(name="lane-backlog", s3_bucket="source", aws_region="us-east-1", destination_bucket="destination")
        session.add(source); session.flush()
        completed = Wave(source_id=source.id, name="completed", max_bytes=1024, restore_days=1,
                         restore_tier="BULK", planner_mode="DYNAMIC", status="COMPLETED",
                         transfer_observed_started_at=now - timedelta(minutes=10),
                         transfer_observed_completed_at=now - timedelta(minutes=5))
        ready = Wave(source_id=source.id, name="ready", max_bytes=1024, restore_days=1,
                     restore_tier="BULK", planner_mode="DYNAMIC", status="RESTORED")
        session.add_all([completed, ready]); session.flush()
        transferred_object = ObjectRecord(source_id=source.id, wave_id=completed.id, object_key="done", size_bytes=1000,
                                          state=ObjectState.TRANSFERRED, transfer_elapsed_seconds=20,
                                          transferred_at=now - timedelta(minutes=5))
        ready_object = ObjectRecord(source_id=source.id, wave_id=ready.id, object_key="next", size_bytes=1_000_000_000_000,
                                    state=ObjectState.RESTORED)
        session.add_all([transferred_object, ready_object]); session.flush()
        transferred_item = TransferQueueItem(source_id=source.id, wave_id=completed.id, object_id=transferred_object.id,
                                             size_bytes=1000, state=TransferQueueState.TRANSFERRED)
        ready_item = TransferQueueItem(source_id=source.id, wave_id=ready.id, object_id=ready_object.id,
                                       size_bytes=1_000_000_000_000, state=TransferQueueState.READY)
        session.add_all([transferred_item, ready_item]); session.flush()
        session.add(TransferLaneSegment(source_id=source.id, wave_id=completed.id, queue_item_id=transferred_item.id,
                                        started_at=now - timedelta(minutes=10), completed_at=now - timedelta(minutes=10),
                                        bytes_transferred=1000))
        session.commit()

        board = flight_board(source_id=source.id, run_id=None, session=session)
        phases = board["transfer_lane"]["phases"]
        observed = next(item for item in phases if not item["planned"])
        projected = next(item for item in phases if item["planned"])
        assert observed["start_at"] == now - timedelta(minutes=10)
        assert observed["end_at"] == now - timedelta(minutes=5)
        assert projected["wave_name"] == "ready"
        assert projected["bytes_transferred"] == 1_000_000_000_000
        assert board["waves"][1]["transfer_queue_projected_start_at"] == projected["start_at"]
        assert board["timeline_end_at"] == projected["end_at"]


def test_flight_board_adds_future_horizon_only_while_pipeline_is_active():
    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine)
    now = datetime.now(timezone.utc).replace(microsecond=0)
    with Session() as session:
        source = Source(name="timeline-horizon", s3_bucket="source", aws_region="us-east-1",
                        destination_bucket="destination")
        session.add(source); session.flush()
        session.add(DynamicPipelineRun(source_id=source.id, status="IN_PROGRESS"))
        session.add(Wave(source_id=source.id, name="restore", max_bytes=1024, restore_days=1,
                         restore_tier="BULK", planner_mode="DYNAMIC", status="RESTORE_SCHEDULED",
                         planned_restore_at=now, planned_transfer_start_at=now + timedelta(hours=48)))
        session.commit()

        active = flight_board(source_id=source.id, run_id=None, session=session)
        assert active["timeline_future_padding_seconds"] == 2 * 24 * 60 * 60
        assert active["timeline_end_at"] == active["timeline_content_end_at"] + timedelta(days=2)

        session.scalar(select(DynamicPipelineRun).where(
            DynamicPipelineRun.source_id == source.id
        )).status = "COMPLETED"
        session.commit()
        completed = flight_board(source_id=source.id, run_id=None, session=session)
        assert completed["timeline_future_padding_seconds"] == 0
        assert completed["timeline_end_at"] == completed["timeline_content_end_at"]


def test_lane_forecast_marks_an_overrun_only_after_the_source_clock_passes_baseline():
    source = Path("app/main.py").read_text(encoding="utf-8")
    assert "source_now >= baseline_end" in source
    assert "prazo de referência já ultrapassado; backlog ainda pendente" in source


def test_continuous_lane_releases_each_observed_object_without_a_percent_threshold():
    worker = Path("app/real_worker.py").read_text(encoding="utf-8")
    assert "def reconcile_restored_transfer_lane" in worker
    assert "def enqueue_available_transfer_objects" in Path("app/main.py").read_text(encoding="utf-8")
    assert "early_transfer_minimum_percent" not in worker


def test_source_arrival_report_uses_calendar_windows_and_frozen_link_estimate():
    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine)
    now = datetime.now(timezone.utc).replace(microsecond=0)
    with Session() as session:
        session.add(RuntimeSettings(max_throughput_mbps=80))
        source = Source(name="arrival", s3_bucket="source", aws_region="us-east-1", destination_bucket="destination")
        session.add(source); session.flush()
        first = Wave(source_id=source.id, name="first", max_bytes=500_000_000, restore_days=1,
                     restore_tier="STANDARD", planned_restore_at=now)
        second = Wave(source_id=source.id, name="second", max_bytes=500_000_000, restore_days=1,
                      restore_tier="STANDARD", planned_restore_at=now + timedelta(hours=13))
        session.add_all([first, second]); session.flush()
        first.restore_observed_at, first.last_restore_available_at = now, now + timedelta(hours=12)
        second.restore_observed_at, second.last_restore_available_at = now + timedelta(hours=13), now + timedelta(hours=25)
        one = ObjectRecord(source_id=source.id, wave_id=first.id, object_key="one", size_bytes=500_000_000,
                           state=ObjectState.TRANSFERRED, restore_requested_at=now,
                           restored_at=now + timedelta(hours=12))
        two = ObjectRecord(source_id=source.id, wave_id=second.id, object_key="two", size_bytes=500_000_000,
                           state=ObjectState.TRANSFERRED, restore_requested_at=now + timedelta(hours=13),
                           restored_at=now + timedelta(hours=25))
        session.add_all([one, two]); session.flush()
        capture_source_completion_estimate(session, source, session.get(RuntimeSettings, 1))
        assert source.completion_estimated_transfer_seconds == 100
        # The final report must retain the execution's 80 Mbps contract even
        # if the operator changes the global limit after the estimate freezes.
        session.get(RuntimeSettings, 1).max_throughput_mbps = 40
        first_item = TransferQueueItem(source_id=source.id, wave_id=first.id, object_id=one.id,
                                       size_bytes=one.size_bytes, state=TransferQueueState.TRANSFERRED)
        second_item = TransferQueueItem(source_id=source.id, wave_id=second.id, object_id=two.id,
                                        size_bytes=two.size_bytes, state=TransferQueueState.TRANSFERRED)
        session.add_all([first_item, second_item]); session.flush()
        # Overlap is copied by two Raijus, but represents 90 seconds of lane
        # calendar time, not 120 worker-seconds.
        session.add_all([
            TransferLaneSegment(source_id=source.id, wave_id=first.id, queue_item_id=first_item.id,
                                started_at=now, completed_at=now + timedelta(seconds=60), bytes_transferred=one.size_bytes),
            TransferLaneSegment(source_id=source.id, wave_id=second.id, queue_item_id=second_item.id,
                                started_at=now + timedelta(seconds=30), completed_at=now + timedelta(seconds=90), bytes_transferred=two.size_bytes),
            TransferLaneMeasurement(source_id=source.id, observed_at=now + timedelta(seconds=20),
                                    aggregate_mbps=60, active_workers=2),
            TransferLaneMeasurement(source_id=source.id, observed_at=now + timedelta(seconds=40),
                                    aggregate_mbps=100, active_workers=4),
            TransferDispatchBatch(source_id=source.id, worker_target=2, observed_lane_mbps=80),
            TransferDispatchBatch(source_id=source.id, worker_target=2, observed_lane_mbps=100),
            TransferDispatchBatch(source_id=source.id, worker_target=2, observed_lane_mbps=120),
        ])
        session.flush()
        report = source_completion_statistics(session, source, completed=True)
        assert report["available"] is True
        assert report["transfer"]["estimated_seconds"] == 100
        assert report["transfer"]["actual_seconds"] == 90
        assert report["transfer"]["difference_seconds"] == -10
        assert report["transfer"]["effective_mbps"] == round(1_000_000_000 * 8 / 90 / 1_000_000, 2)
        assert report["transfer"]["observed_link_mbps"] == {
            "minimum": 80.0, "average": 100.0, "maximum": 120.0, "samples": 3,
        }
        chart = source_throughput_samples(source.id, buckets=24, session=session)
        assert chart["limit_mbps"] == 80
        assert chart["samples"] == 2
        assert chart["measurement_samples"] == 2
        assert chart["basis"] == "MEASURED_WITH_RECONSTRUCTED_HISTORY"
        assert chart["coverage"] == {"measured_points": 1, "reconstructed_points": 1}
        assert chart["points"] == [
            {"at": now + timedelta(seconds=22.5), "minimum_mbps": 80.0,
             "average_mbps": 80.0, "maximum_mbps": 80.0,
             "average_active_raijus": 3.0, "minimum_active_raijus": 2,
             "maximum_active_raijus": 4, "provenance": "MEASURED", "samples": 2},
            {"at": now + timedelta(seconds=67.5), "minimum_mbps": 80.0,
             "average_mbps": 80.0, "maximum_mbps": 80.0,
             "average_active_raijus": 1.33, "minimum_active_raijus": 1,
             "maximum_active_raijus": 2, "provenance": "RECONSTRUCTED", "samples": 1},
        ]
        assert report["transfer"]["utilization_percent"] > 100
        assert report["restore"]["actual_seconds"] == 24 * 3600
        assert report["idle"]["restore_queue_seconds"] == 3600
        assert report["idle"]["transfer_lane_seconds"] == 0
        assert report["estimate_basis"]["schema"] == 3
        assert report["estimate_basis"]["planner"] == "v10-documented-service-window"
        assert report["estimate_basis"]["restore_forecast"] == {
            "bulk": {"first_seconds": 48 * 3600, "complete_seconds": 48 * 3600},
            "standard": {"first_seconds": 12 * 3600, "complete_seconds": 12 * 3600},
        }


def test_source_arrival_report_is_hidden_until_integrity_completion():
    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine)
    with Session() as session:
        source = Source(name="arrival-pending", s3_bucket="source", aws_region="us-east-1", destination_bucket="destination")
        session.add(source); session.flush()
        assert source_completion_statistics(session, source, completed=False)["available"] is False


def test_source_deep_audit_queues_eligible_waves_in_creation_order():
    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine)
    with Session() as session:
        source = Source(name="source-audit", s3_bucket="source", aws_region="us-east-1", destination_bucket="destination")
        session.add(source); session.flush()
        first = Wave(source_id=source.id, name="first", max_bytes=1, restore_days=1, restore_tier="BULK", status="COMPLETED")
        second = Wave(source_id=source.id, name="second", max_bytes=1, restore_days=1, restore_tier="BULK", status="TRANSFERRED")
        session.add_all([first, second]); session.flush()
        session.add_all([
            ObjectRecord(source_id=source.id, wave_id=first.id, object_key="one", size_bytes=10),
            ObjectRecord(source_id=source.id, wave_id=second.id, object_key="two", size_bytes=20),
        ])
        session.commit()
        preview = source_deep_audit_preview(source.id, session=session)
        assert (preview["waves"], preview["objects"], preview["bytes"]) == (2, 2, 30)
        result = start_source_deep_audit(source.id, DeepAuditStart(confirmed=True), session=session)
        assert result["wave_ids"] == [first.id, second.id]
        tasks = list(session.scalars(select(Task).where(Task.kind == "VERIFY_WAVE").order_by(Task.id)))
        assert [task.wave_id for task in tasks] == [first.id, second.id]


def test_source_summary_keeps_final_report_out_of_selection_path():
    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine)
    with Session() as session:
        source = Source(name="final-report-on-demand", s3_bucket="source", aws_region="us-east-1",
                        destination_bucket="destination", status="DISCOVERED")
        session.add(source); session.flush()
        session.add_all([
            ObjectRecord(source_id=source.id, object_key="done", size_bytes=1,
                         storage_class="STANDARD", state=ObjectState.VERIFIED,
                         delivery_integrity_status="OCI_ACCEPTED"),
            ObjectRecord(source_id=source.id, object_key="archive", size_bytes=2,
                         storage_class="DEEP_ARCHIVE", state=ObjectState.VERIFIED,
                         delivery_integrity_status="OCI_ACCEPTED"),
        ])
        session.commit()
        object_reads = []
        def record_object_read(_connection, _cursor, statement, _parameters, _context, _executemany):
            if statement.lstrip().upper().startswith("SELECT") and "FROM objects" in statement:
                object_reads.append(statement)
        event.listen(engine, "before_cursor_execute", record_object_read)
        try:
            summary = source_summary(source.id, session=session)
        finally:
            event.remove(engine, "before_cursor_execute", record_object_read)
        assert len(object_reads) == 1
        assert summary["completion_statistics_available"] is True
        assert summary["discovery"]["inventory_health"]["state"] == "UNKNOWN"
        assert "completion_statistics" not in summary
        assert summary["storage_classes"] == ["DEEP_ARCHIVE", "STANDARD"]
        assert summary["storage_class_sizes"] == [
            {"storage_class": "DEEP_ARCHIVE", "objects": 1, "bytes": 2},
            {"storage_class": "STANDARD", "objects": 1, "bytes": 1},
        ]
        assert "available" in source_completion_report(source.id, session=session)


def test_source_delete_guard_uses_indexed_existence_instead_of_object_count():
    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine)
    with Session() as session:
        source = Source(name="source-delete-guard", s3_bucket="source", aws_region="us-east-1",
                        destination_bucket="destination")
        session.add(source)
        session.flush()
        session.add(ObjectRecord(source_id=source.id, object_key="unassigned", size_bytes=1,
                                 storage_class="STANDARD", state=ObjectState.DISCOVERED))
        session.commit()
        object_reads = []
        def record_object_read(_connection, _cursor, statement, _parameters, _context, _executemany):
            if "FROM objects" in statement:
                object_reads.append(statement)
        event.listen(engine, "before_cursor_execute", record_object_read)
        try:
            assert source_has_executed_wave(session, source.id) is False
        finally:
            event.remove(engine, "before_cursor_execute", record_object_read)
        assert len(object_reads) == 1
        assert "EXISTS" in object_reads[0]
        assert "objects.state IN" in object_reads[0]


def test_source_listing_predicates_skip_inventory_when_batch_wave_proves_execution():
    from app.main import source_route_is_locked

    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    with sessionmaker(bind=engine)() as session:
        source = Source(name="submitted-batch", s3_bucket="source", aws_region="us-east-1",
                        destination_bucket="destination")
        session.add(source)
        session.flush()
        session.add(Wave(id=1902, source_id=source.id, name="submitted", max_bytes=1,
                         restore_days=1, restore_tier="BULK", batch_job_id="batch-1902"))
        session.commit()
        object_reads = []
        def record_object_read(_connection, _cursor, statement, _parameters, _context, _executemany):
            if "FROM objects" in statement:
                object_reads.append(statement)
        event.listen(engine, "before_cursor_execute", record_object_read)
        try:
            assert source_route_is_locked(session, source.id) is True
            assert source_has_executed_wave(session, source.id) is True
        finally:
            event.remove(engine, "before_cursor_execute", record_object_read)
        assert object_reads == []


def test_dynamic_prediction_prefers_p75_history_then_conservative_link_model():
    settings = type("Settings", (), {"multipart_part_size_mib": 64, "max_throughput_mbps": 1000, "transfer_workers": 4})()
    obj = type("Object", (), {"size_bytes": 512 * 1024})()
    historical, samples = predict_object_transfer_seconds(obj, settings, {"up_to_1_mib": {"samples": 5, "p75_seconds": 3.5}})
    fallback, fallback_samples = predict_object_transfer_seconds(obj, settings, {})
    assert (historical, samples) == (3.5, 5)
    assert fallback > 0 and fallback_samples == 0
    assert percentile_75([1, 2, 3, 4]) == 3


def test_dynamic_schedule_starts_bulk_restore_before_predicted_transfer_window():
    now = datetime(2026, 8, 20, 12, 0, tzinfo=timezone.utc)
    times = dynamic_schedule_times(now, [{"restore_tier": "BULK", "predicted_transfer_seconds": 3600}], 6 * 3600)
    restore_at, transfer_at = times[0]
    assert restore_at == now
    assert transfer_at == now + __import__("datetime").timedelta(hours=48)


def test_dynamic_schedule_uses_safety_to_advance_later_restore_not_delay_first_wave():
    now = datetime(2026, 8, 20, 12, 0, tzinfo=timezone.utc)
    plans = [
        {"restore_tier": "BULK", "predicted_transfer_seconds": 60 * 3600},
        {"restore_tier": "BULK", "predicted_transfer_seconds": 3600},
    ]
    first, second = dynamic_schedule_times(now, plans, 6 * 3600)
    assert first == (now, now + __import__("datetime").timedelta(hours=48))
    assert second[1] == now + __import__("datetime").timedelta(hours=108)
    assert second[0] == now + __import__("datetime").timedelta(hours=54)


def test_dynamic_scheduler_uses_a_durable_restore_horizon_and_not_all_jobs_at_once():
    import inspect
    from app import main
    source = Path("app/main.py").read_text(encoding="utf-8")
    worker = Path("app/real_worker.py").read_text(encoding="utf-8")
    assert "def release_dynamic_restore_horizon" in source
    assert "restore_horizon_waves" in source
    assert "materialize_dynamic_pipeline_horizon" in source
    assert "release_dynamic_restore_horizon(session, settings)" not in inspect.getsource(main._create_import_continuous_pipeline_once)
    assert "release_dynamic_restore_horizon(session, settings,maintenance_checkpoint=controller_checkpoint)" in worker


def test_dynamic_pipeline_horizon_waits_for_transfer_completion():
    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine)
    now = datetime(2026, 8, 25, 12, 0, tzinfo=timezone.utc)
    with Session() as session:
        source = Source(id=965, name="adaptive-horizon", s3_bucket="source", aws_region="us-east-1", destination_bucket="destination")
        settings = RuntimeSettings(id=1, dynamic_restore_horizon_waves=3)
        run = DynamicPipelineRun(id=966, source_id=source.id, status="SCHEDULED", scheduled_restores=True,
                                 target_max_bytes=100, target_transfer_seconds=3600, max_objects=100,
                                 restore_days=1, restore_tier="BULK", restore_horizon_waves=3)
        session.add_all([source, settings, run])
        session.add_all([
            ObjectRecord(id=967 + index, source_id=source.id, object_key=f"file-{index}", size_bytes=60,
                         state=ObjectState.DISCOVERED)
            for index in range(5)
        ])
        session.flush()
        first_batch = materialize_dynamic_pipeline_horizon(session, settings, run, now=now)
        assert len(first_batch) == 2
        assert session.scalar(select(func.count(Wave.id)).where(Wave.pipeline_run_id == run.id)) == 2
        assert session.scalar(select(func.count(ObjectRecord.id)).where(ObjectRecord.wave_id.is_not(None))) == 2
        # A STANDARD wave may have no restore at all. Transfer backlog still
        # occupies one of the two outstanding-wave slots.
        first_batch[0].status = "TRANSFER_DRAINING"
        second_batch = materialize_dynamic_pipeline_horizon(session, settings, run, now=now)
        assert second_batch == []
        assert session.scalar(select(func.count(Wave.id)).where(Wave.pipeline_run_id == run.id)) == 2
        first_batch[0].status = "COMPLETED"
        third_batch = materialize_dynamic_pipeline_horizon(session, settings, run, now=now)
        assert len(third_batch) == 1
        assert session.scalar(select(func.count(Wave.id)).where(Wave.pipeline_run_id == run.id)) == 3
        assert session.scalar(select(func.count(ObjectRecord.id)).where(ObjectRecord.wave_id.is_not(None))) == 3


def test_continuous_pipeline_refill_uses_object_rate_for_tiny_files():
    import app.main as main

    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    with sessionmaker(bind=engine)() as session:
        source = Source(name="tiny-files", s3_bucket="source", aws_region="us-east-1",
                        destination_bucket="destination")
        settings = RuntimeSettings(id=1, max_throughput_mbps=1000,
                                   continuous_transfer_target_buffer_seconds=50)
        session.add_all([source, settings]); session.flush()
        wave = Wave(source_id=source.id, name="wave", max_bytes=1000,
                    restore_days=1, restore_tier="BULK")
        session.add(wave); session.flush()
        items = [TransferQueueItem(source_id=source.id, wave_id=wave.id,
                                   object_id=index, size_bytes=1,
                                   state=TransferQueueState.READY)
                 for index in (1, 2)]
        session.add_all([ObjectRecord(id=index, source_id=source.id,
                                      object_key=str(index), size_bytes=1)
                         for index in (1, 2)])
        session.add_all(items); session.flush()
        assert not main.continuous_pipeline_needs_next_wave(session, source.id, settings)
        now = datetime.now(timezone.utc)
        session.add(TransferLaneSegment(source_id=source.id, wave_id=wave.id,
                                        queue_item_id=items[0].id, bytes_transferred=1,
                                        started_at=now - timedelta(seconds=101),
                                        completed_at=now - timedelta(seconds=1)))
        session.flush()
        assert not main.continuous_pipeline_needs_next_wave(session, source.id, settings)
        settings.continuous_transfer_target_buffer_seconds = 250
        assert main.continuous_pipeline_needs_next_wave(session, source.id, settings)


def test_wave_heads_do_not_scan_object_inventory():
    import app.main as main

    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    with sessionmaker(bind=engine)() as session:
        source = Source(name="wave-heads", s3_bucket="source", aws_region="us-east-1",
                        destination_bucket="destination")
        session.add(source); session.flush()
        wave = Wave(source_id=source.id, name="first", max_bytes=100,
                    restore_days=3, restore_tier="BULK", status="TRANSFER_DRAINING")
        session.add(wave); session.flush()
        statements = []
        def capture(_connection, _cursor, statement, _parameters, _context, _many):
            statements.append(statement.lower())
        event.listen(engine, "before_cursor_execute", capture)
        try:
            heads = main.list_wave_heads(source.id, session)
        finally:
            event.remove(engine, "before_cursor_execute", capture)
        assert heads == [{"id": wave.id, "name": "first", "status": "TRANSFER_DRAINING",
                          "restore_tier": "BULK", "restore_days": 3, "creation_configuration_id": None}]
        assert not any("objects" in statement or "transfer_queue_items" in statement
                       for statement in statements)


def test_dynamic_replan_preserves_submitted_waves_and_exposes_forecast():
    source = Path("app/main.py").read_text(encoding="utf-8")
    worker = Path("app/real_worker.py").read_text(encoding="utf-8")
    assert "def replan_dynamic_pipeline" in source
    assert 'Task.kind == "SUBMIT_BATCH_RESTORE"' in source
    assert 'and not has_batch_task\n                        and wave.status == "RESTORE_SCHEDULED"):' in source
    assert '"pipeline_completion_at"' in source
    assert "replan_dynamic_pipeline(session, settings, _source_id=identity)" in worker
    assert "replan_controller_sources(session,maintenance_checkpoint=controller_checkpoint)" in worker


def test_dynamic_restore_slot_correction_is_persisted_independently_of_lane_forecast():
    source = Path("app/main.py").read_text(encoding="utf-8")
    assert "materially_changed_schedule(" in source
    assert "transfer_schedule_changed" in source
    assert "restore_schedule_changed" in source
    assert "scheduler_now = now or source_scheduler_clock(run.source).effective_now" in source


def test_restore_release_checks_maximum_buffer_after_adding_candidate_wave():
    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine)
    initial = datetime(2026, 8, 25, 12, 0, tzinfo=timezone.utc)
    with Session() as session:
        source = Source(id=1120, name="post-release-ceiling", s3_bucket="source",
                        aws_region="us-east-1", destination_bucket="destination")
        settings = RuntimeSettings(
            id=1, max_throughput_mbps=1100,
            dynamic_restore_max_slots=2,
            continuous_transfer_min_buffer_seconds=3 * 3600,
            continuous_transfer_target_buffer_seconds=6 * 3600,
            continuous_transfer_max_buffer_seconds=24 * 3600,
        )
        run = DynamicPipelineRun(
            id=1121, source_id=source.id, status="SCHEDULED",
            scheduled_restores=True, restore_horizon_waves=3,
            restore_days=7, restore_tier="BULK",
        )
        waves = [
            Wave(
                id=1122 + index, source_id=source.id, pipeline_run_id=run.id,
                name=f"wave-{index + 1}", max_bytes=1, restore_days=7,
                restore_tier="BULK", status="RESTORE_SCHEDULED",
                planner_mode="DYNAMIC", planned_restore_at=initial,
                planned_transfer_start_at=initial + timedelta(hours=48),
                predicted_transfer_seconds=20 * 3600,
                predicted_restore_first_seconds=48 * 3600,
            )
            for index in range(2)
        ]
        session.add_all([source, settings, run, *waves]); session.flush()
        session.add_all([
            ObjectRecord(
                id=1130 + index, source_id=source.id, wave_id=wave.id,
                object_key=f"archive-{index}.bin", size_bytes=1,
                state=ObjectState.WAVE_ASSIGNED,
            )
            for index, wave in enumerate(waves)
        ])
        session.flush()

        assert release_dynamic_restore_horizon(session, settings, now=initial) == 1
        released_wave_ids = set(session.scalars(select(Task.wave_id).where(
            Task.kind == "SUBMIT_BATCH_RESTORE"
        )))
        assert released_wave_ids == {waves[0].id}


def test_restore_deadline_releases_a_continuity_seed_despite_buffer_ceiling():
    """A scheduled wave may not miss its AWS lead merely to preserve a heuristic cap."""
    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine)
    initial = datetime(2026, 9, 20, 12, 0, tzinfo=timezone.utc)
    with Session() as session:
        source = Source(id=1225, name="continuity-deadline", s3_bucket="source",
                        aws_region="us-east-1", destination_bucket="destination")
        settings = RuntimeSettings(
            id=1, dynamic_restore_max_slots=2,
            dynamic_restore_safety_seconds=6 * 3600,
            continuous_transfer_min_buffer_seconds=3 * 3600,
            continuous_transfer_target_buffer_seconds=6 * 3600,
            continuous_transfer_max_buffer_seconds=24 * 3600,
        )
        run = DynamicPipelineRun(id=1226, source_id=source.id, status="SCHEDULED",
                                 scheduled_restores=True, restore_horizon_waves=3,
                                 restore_safety_seconds=6 * 3600)
        active = Wave(id=1227, source_id=source.id, pipeline_run_id=run.id,
                      name="active", max_bytes=1, restore_days=7, restore_tier="BULK",
                      status="RESTORING", planner_mode="DYNAMIC",
                      planned_restore_at=initial - timedelta(hours=1),
                      planned_transfer_start_at=initial + timedelta(hours=48))
        waiting = Wave(id=1228, source_id=source.id, pipeline_run_id=run.id,
                       name="deadline", max_bytes=1, restore_days=7, restore_tier="BULK",
                       status="RESTORE_SCHEDULED", planner_mode="DYNAMIC",
                       planned_restore_at=initial,
                       # The lane handoff is 54h away, so its public BULK
                       # window plus 6h reserve makes submission due now.
                       planned_transfer_start_at=initial + timedelta(hours=54),
                       predicted_restore_first_seconds=48 * 3600,
                       predicted_transfer_seconds=30 * 3600)
        session.add_all([source, settings, run, active, waiting])
        session.flush()
        session.add(Task(wave_id=active.id, kind="SUBMIT_BATCH_RESTORE", state=TaskState.SUCCEEDED))
        session.add(ObjectRecord(id=1229, source_id=source.id, wave_id=waiting.id,
                                 object_key="deadline.bin", size_bytes=1,
                                 state=ObjectState.WAVE_ASSIGNED))
        session.flush()

        assert release_dynamic_restore_horizon(session, settings, now=initial) == 1
        assert session.scalar(select(Task.id).where(
            Task.wave_id == waiting.id, Task.kind == "SUBMIT_BATCH_RESTORE"
        )) is not None
        event = session.scalar(select(Event).where(
            Event.wave_id == waiting.id, Event.kind == "DYNAMIC_RESTORE_RELEASED"
        ))
        assert event is not None
        assert "latest safe submission deadline reached" in event.message
        assert waiting.restore_submission_deadline_at == initial


@pytest.mark.parametrize("backlog_hours,expected_releases", [(52, 0), (50, 1)])
def test_later_small_restore_overtakes_an_oversized_wave_only_below_minimum_buffer(
    monkeypatch, backlog_hours, expected_releases
):
    import app.main as main

    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine)
    initial = datetime(2026, 9, 23, 12, 0, tzinfo=timezone.utc)
    monkeypatch.setattr(
        main, "continuous_lane_backlog_seconds",
        lambda _session, _source_id: backlog_hours * 3600,
    )
    with Session() as session:
        source = Source(id=1250, name=f"ordered-{backlog_hours}", s3_bucket="source",
                        aws_region="us-east-1", destination_bucket="destination")
        settings = RuntimeSettings(
            id=1, dynamic_restore_max_slots=2,
            continuous_transfer_min_buffer_seconds=3 * 3600,
            continuous_transfer_target_buffer_seconds=6 * 3600,
            continuous_transfer_max_buffer_seconds=24 * 3600,
        )
        run = DynamicPipelineRun(
            id=1251, source_id=source.id, status="SCHEDULED",
            scheduled_restores=True, restore_horizon_waves=3,
            restore_safety_seconds=6 * 3600,
        )
        active = Wave(
            id=1252, source_id=source.id, pipeline_run_id=run.id,
            name="active", max_bytes=1, restore_days=7, restore_tier="BULK",
            status="RESTORING", planner_mode="DYNAMIC",
            planned_restore_at=initial - timedelta(days=2),
            planned_transfer_start_at=initial,
            predicted_restore_first_seconds=48 * 3600,
            predicted_transfer_seconds=3600,
        )
        oversized = Wave(
            id=1253, source_id=source.id, pipeline_run_id=run.id,
            name="older-oversized", max_bytes=1, restore_days=7, restore_tier="BULK",
            status="RESTORE_SCHEDULED", planner_mode="DYNAMIC",
            planned_restore_at=initial,
            planned_transfer_start_at=initial + timedelta(days=3),
            predicted_restore_first_seconds=48 * 3600,
            predicted_transfer_seconds=30 * 3600,
        )
        smaller = Wave(
            id=1254, source_id=source.id, pipeline_run_id=run.id,
            name="later-small", max_bytes=1, restore_days=7, restore_tier="BULK",
            status="RESTORE_SCHEDULED", planner_mode="DYNAMIC",
            planned_restore_at=initial + timedelta(days=1),
            planned_transfer_start_at=initial + timedelta(days=4),
            predicted_restore_first_seconds=48 * 3600,
            predicted_transfer_seconds=2 * 3600,
        )
        session.add_all([source, settings, run, active, oversized, smaller]); session.flush()
        session.add(Task(
            wave_id=active.id, kind="SUBMIT_BATCH_RESTORE", state=TaskState.SUCCEEDED
        ))
        session.add_all([
            ObjectRecord(source_id=source.id, wave_id=oversized.id,
                         object_key="older.bin", size_bytes=1,
                         state=ObjectState.WAVE_ASSIGNED),
            ObjectRecord(source_id=source.id, wave_id=smaller.id,
                         object_key="later.bin", size_bytes=1,
                         state=ObjectState.WAVE_ASSIGNED),
        ])
        session.flush()

        assert release_dynamic_restore_horizon(session, settings, now=initial) == expected_releases
        smaller_task = session.scalar(select(Task.id).where(
            Task.wave_id == smaller.id, Task.kind == "SUBMIT_BATCH_RESTORE"
        ))
        if expected_releases:
            assert smaller_task is not None
            evidence = session.scalar(select(Event).where(
                Event.wave_id == smaller.id,
                Event.kind == "DYNAMIC_RESTORE_EARLY_RELEASED",
            ))
            assert evidence is not None
            assert str(oversized.id) in evidence.message
            assert "below minimum" in evidence.message
        else:
            assert smaller_task is None
            held = session.scalar(select(Event).where(
                Event.wave_id == smaller.id,
                Event.kind == "DYNAMIC_RESTORE_ORDER_HELD",
            ))
            assert held is not None
            assert str(oversized.id) in held.message


def test_restore_release_records_why_a_due_wave_remains_unsubmitted():
    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine)
    initial = datetime(2026, 9, 20, 12, 0, tzinfo=timezone.utc)
    with Session() as session:
        source = Source(id=1220, name="restore-deferral", s3_bucket="source",
                        aws_region="us-east-1", destination_bucket="destination")
        settings = RuntimeSettings(id=1, dynamic_restore_max_slots=2)
        run = DynamicPipelineRun(id=1221, source_id=source.id, status="SCHEDULED",
                                 scheduled_restores=True, restore_horizon_waves=3)
        active = [
            Wave(id=1222 + index, source_id=source.id, pipeline_run_id=run.id,
                 name=f"active-{index}", max_bytes=1, restore_days=7,
                 restore_tier="BULK", status="RESTORING", planner_mode="DYNAMIC",
                 planned_restore_at=initial, planned_transfer_start_at=initial + timedelta(hours=48))
            for index in range(2)
        ]
        waiting = Wave(id=1224, source_id=source.id, pipeline_run_id=run.id,
                       name="waiting", max_bytes=1, restore_days=7, restore_tier="BULK",
                       status="RESTORE_SCHEDULED", planner_mode="DYNAMIC",
                       planned_restore_at=initial - timedelta(minutes=1),
                       restore_submission_deadline_at=initial - timedelta(minutes=1),
                       planned_transfer_start_at=initial + timedelta(hours=48))
        session.add_all([source, settings, run, *active, waiting]); session.flush()
        session.add_all([
            Task(wave_id=wave.id, kind="SUBMIT_BATCH_RESTORE", state=TaskState.SUCCEEDED)
            for wave in active
        ])
        session.flush()

        assert release_dynamic_restore_horizon(session, settings, now=initial) == 0
        event = session.scalar(select(Event).where(
            Event.wave_id == waiting.id, Event.kind == "DYNAMIC_RESTORE_DEFERRED"
        ))
        assert event is not None
        assert "restore slot" in event.message
        deadline_events = list(session.scalars(select(Event).where(
            Event.wave_id == waiting.id,
            Event.kind == "DYNAMIC_RESTORE_DEADLINE_MISSED",
        )))
        assert len(deadline_events) == 1
        assert "01:00" in deadline_events[0].message
        assert release_dynamic_restore_horizon(
            session, settings, now=initial + timedelta(minutes=20)
        ) == 0
        assert session.scalar(select(func.count(Event.id)).where(
            Event.wave_id == waiting.id,
            Event.kind == "DYNAMIC_RESTORE_DEADLINE_MISSED",
        )) == 1


def test_dynamic_repacking_is_debounced_and_forecasts_require_material_change():
    source = Path("app/main.py").read_text(encoding="utf-8")
    assert "DYNAMIC_REPACK_MIN_NEW_SAMPLES = 100" in source
    assert "DYNAMIC_REPACK_MIN_INTERVAL_SECONDS = 3600" in source
    assert "materially_changed_duration(" in source
    assert "Hysteresis must govern both persistence and placement" in source
    assert "already-earned restore eligibility follow the wall clock" in source


def test_connection_api_limits_are_durable_and_used_by_workers():
    source = Path("app/main.py").read_text(encoding="utf-8")
    worker = Path("app/real_worker.py").read_text(encoding="utf-8")
    assert {"discovery_requests_per_second", "restore_poll_requests_per_second", "restore_poll_concurrency"} <= set(AwsConnection.__table__.columns.keys())
    assert "/operational-limits" in source
    assert 'getattr(connection, "discovery_requests_per_second"' in worker
    assert 'getattr(connection, "restore_poll_requests_per_second"' in worker


def test_transfer_lane_releases_the_best_eligible_wave_and_remains_exclusive():
    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine)
    initial = datetime(2026, 8, 25, 12, 0, tzinfo=timezone.utc)
    with Session() as session:
        source = Source(id=980, name="one-transfer-lane", s3_bucket="source", aws_region="us-east-1", destination_bucket="destination")
        run = DynamicPipelineRun(id=981, source_id=source.id, scheduled_restores=True)
        first = Wave(id=982, source_id=source.id, pipeline_run_id=run.id, name="wave-001", max_bytes=1,
                     restore_days=1, restore_tier="BULK", status="RESTORING", planner_mode="DYNAMIC",
                     planned_transfer_start_at=initial)
        later = Wave(id=983, source_id=source.id, pipeline_run_id=run.id, name="wave-002", max_bytes=1,
                     restore_days=1, restore_tier="BULK", status="RESTORED", planner_mode="DYNAMIC",
                     planned_transfer_start_at=initial + timedelta(hours=1))
        restored = ObjectRecord(id=984, source_id=source.id, wave_id=later.id, object_key="ready.bin",
                                size_bytes=1, state=ObjectState.RESTORED)
        session.add_all([source, run, first, later, restored]); session.flush()
        # The earlier wave is still restoring but has no readable object.
        # Raikou must not leave the continuous lane idle waiting for it.
        enqueue_available_transfer_objects(session, later)
        assert ensure_transfer_task(session, later) is True
        assert session.scalar(select(Task.id).where(Task.wave_id == later.id)) is not None
        session.add(ObjectRecord(id=985, source_id=source.id, wave_id=first.id,
                                 object_key="first-ready.bin", size_bytes=1,
                                 state=ObjectState.RESTORED))
        session.flush()
        enqueue_available_transfer_objects(session, first)
        # A second durable transfer task cannot be created while the lane is
        # already assigned, even if another wave is now eligible.
        assert ensure_transfer_task(session, first) is False


def test_continuous_lane_uses_each_available_object_without_a_percent_threshold():
    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine)
    with Session() as session:
        source = Source(id=988, name="continuous-release", s3_bucket="source",
                        aws_region="us-east-1", destination_bucket="destination")
        wave = Wave(
            id=989, source_id=source.id, name="wave-001", max_bytes=100,
            restore_days=1, restore_tier="BULK", status="RESTORING",
            predicted_transfer_seconds=600,
        )
        session.add_all([source, wave])
        # One observed object is sufficient.  The global reservoir drives
        # restore scheduling; it must not delay an already restored object.
        session.add_all([
            ObjectRecord(id=990, source_id=source.id, wave_id=wave.id, object_key="ready.bin",
                         size_bytes=15, state=ObjectState.RESTORED,
                         planned_transfer_seconds=60),
            ObjectRecord(id=991, source_id=source.id, wave_id=wave.id, object_key="pending.bin",
                         size_bytes=85, state=ObjectState.RESTORING,
                         planned_transfer_seconds=540),
        ])
        session.flush()
        assert enqueue_available_transfer_objects(session, wave) == 1
        item = session.scalar(select(TransferQueueItem).where(TransferQueueItem.wave_id == wave.id))
        assert item is not None
        assert item.state == TransferQueueState.READY
        assert item.object_id == 990


def test_continuous_lane_admission_is_idempotent_and_bounded_for_large_waves():
    """A Raikou admission pass must not materialize a whole restored wave."""
    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine)
    with Session() as session:
        source = Source(id=992, name="paged-admission", s3_bucket="source",
                        aws_region="us-east-1", destination_bucket="destination")
        wave = Wave(id=993, source_id=source.id, name="wave-001", max_bytes=2_000,
                    restore_days=1, restore_tier="BULK", status="RESTORING")
        session.add_all([source, wave])
        # The production page is 1,000 rows. Keep one extra object so the
        # test proves the next durable pass continues exactly where it left.
        session.add_all([
            ObjectRecord(
                source_id=source.id, wave_id=wave.id, object_key=f"object-{index:04d}",
                size_bytes=1, state=ObjectState.RESTORED,
            )
            for index in range(1_001)
        ])
        session.flush()
        assert enqueue_available_transfer_objects(session, wave) == 1_000
        assert session.scalar(select(func.count(TransferQueueItem.id))) == 1_000
        assert enqueue_available_transfer_objects(session, wave) == 1
        assert session.scalar(select(func.count(TransferQueueItem.id))) == 1_001


def test_reapproved_restore_reuses_cancelled_lane_item_without_deleting_segments():
    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine)
    with Session() as session:
        source = Source(id=994, name="reapproved", s3_bucket="source",
                        aws_region="us-east-1", destination_bucket="destination")
        wave = Wave(id=995, source_id=source.id, name="wave-001", max_bytes=10,
                    restore_days=1, restore_tier="BULK", status="RESTORING")
        obj = ObjectRecord(id=996, source_id=source.id, wave_id=wave.id,
                           object_key="again.bin", size_bytes=10,
                           state=ObjectState.RESTORED)
        session.add_all([source, wave, obj]); session.flush()
        item = TransferQueueItem(id=997, source_id=source.id, wave_id=wave.id,
                                 object_id=obj.id, size_bytes=10,
                                 state=TransferQueueState.CANCELLED)
        session.add(item); session.flush()
        session.add(TransferLaneSegment(source_id=source.id, wave_id=wave.id,
                                        queue_item_id=item.id, bytes_transferred=10))
        session.flush()
        assert enqueue_available_transfer_objects(session, wave) == 1
        assert session.scalar(select(func.count(TransferQueueItem.id))) == 1
        assert session.get(TransferQueueItem, item.id).state == TransferQueueState.READY
        assert session.scalar(select(func.count(TransferLaneSegment.id))) == 1


def test_transfer_lane_priority_and_claim_paths_use_bounded_candidate_pages():
    source = Path("app/main.py").read_text(encoding="utf-8")
    worker = Path("app/real_worker.py").read_text(encoding="utf-8")
    assert "TRANSFER_LANE_ADMISSION_PAGE_SIZE = 1_000" in source
    assert "TRANSFER_LANE_PRIORITY_REFRESH_PAGE_SIZE = 1_000" in source
    assert ".limit(TRANSFER_LANE_ADMISSION_PAGE_SIZE)" in source
    assert ".limit(TRANSFER_LANE_PRIORITY_REFRESH_PAGE_SIZE)" in source
    assert ".limit(TRANSFER_LANE_CLAIM_CANDIDATE_PAGE_SIZE)" in worker
    assert "Recovery is invoked on every claim. Bound it just like admission" in worker


def test_transfer_queue_explains_the_next_durable_raikou_decision():
    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine)
    with Session() as session:
        source = Source(id=419, name="decision-source", s3_bucket="source", aws_region="us-east-1", destination_bucket="destination")
        wave = Wave(id=420, source_id=source.id, name="wave-420", max_bytes=1024, restore_days=1, restore_tier="BULK", status="RESTORING")
        obj = ObjectRecord(id=421, source_id=source.id, wave_id=wave.id, object_key="next.bin", size_bytes=1024, state=ObjectState.RESTORED)
        item = TransferQueueItem(id=422, source_id=source.id, wave_id=wave.id, object_id=obj.id, size_bytes=1024,
                                 state=TransferQueueState.READY, priority_score=96, priority_band="CRITICAL",
                                 decision_reason="restore expiry risk", predicted_transfer_seconds=2)
        session.add_all([source, wave, obj, item]); session.commit()
        decision = transfer_queue(session)["continuous_lane"]["next_decision"]
        assert decision["state"] == "READY_FOR_DISPATCH"
        assert decision["item_id"] == item.id
        assert decision["wave_name"] == "wave-420"
        assert decision["priority_band"] == "CRITICAL"
        assert decision["reason"] == "restore expiry risk"


def test_priority_refresh_preserves_last_transfer_error_evidence():
    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine)
    now = datetime.now(timezone.utc)
    with Session() as session:
        source = Source(name="retry-evidence", s3_bucket="source", aws_region="us-east-1",
                        destination_bucket="destination")
        settings = RuntimeSettings(id=1, max_throughput_mbps=1100)
        session.add_all([source, settings]); session.flush()
        wave = Wave(source_id=source.id, name="wave", max_bytes=1, restore_days=1,
                    restore_tier="BULK", status="TRANSFER_DRAINING")
        session.add(wave); session.flush()
        obj = ObjectRecord(source_id=source.id, wave_id=wave.id, object_key="retry.bin",
                           size_bytes=1, state=ObjectState.RESTORED, restored_at=now)
        session.add(obj); session.flush()
        evidence = {"message": "provider reset the stream", "attempt": 3, "at": now.isoformat()}
        item = TransferQueueItem(source_id=source.id, wave_id=wave.id, object_id=obj.id,
                                 size_bytes=1, state=TransferQueueState.RETRY_WAIT,
                                 available_at=now, priority_details_json=json.dumps({
                                     "last_transfer_error": evidence,
                                 }))
        session.add(item); session.flush()

        refresh_transfer_queue_priorities(session, source.id, now=now + timedelta(minutes=1))
        details = json.loads(item.priority_details_json)
        assert details["last_transfer_error"] == evidence


def test_priority_expiry_atomically_marks_item_object_and_wave():
    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine)
    now = datetime.now(timezone.utc)
    with Session() as session:
        source = Source(name="atomic-expiry", s3_bucket="source", aws_region="us-east-1",
                        destination_bucket="destination")
        settings = RuntimeSettings(id=1, max_throughput_mbps=1100)
        session.add_all([source, settings]); session.flush()
        wave = Wave(source_id=source.id, name="wave", max_bytes=1, restore_days=1,
                    restore_tier="BULK", status="TRANSFER_DRAINING")
        session.add(wave); session.flush()
        obj = ObjectRecord(source_id=source.id, wave_id=wave.id, object_key="expired.bin",
                           size_bytes=1, state=ObjectState.RESTORED, restored_at=now,
                           restore_expires_at=now - timedelta(seconds=1))
        session.add(obj); session.flush()
        item = TransferQueueItem(source_id=source.id, wave_id=wave.id, object_id=obj.id,
                                 size_bytes=1, state=TransferQueueState.READY,
                                 available_at=now, restore_expires_at=obj.restore_expires_at)
        session.add(item); session.flush()

        refresh_transfer_queue_priorities(session, source.id, now=now)

        assert item.state == TransferQueueState.REAPPROVAL_REQUIRED
        assert obj.state == ObjectState.RESTORE_REQUESTED
        assert wave.status == "RESTORE_REAPPROVAL_REQUIRED"
        assert wave.restore_reapproval_required is True
        assert wave.restore_reapproval_reason == item.decision_reason
        assert wave.restore_reapproval_detected_at is not None


def test_selective_reapproval_preserves_completed_objects_and_multipart_checkpoint():
    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine)
    now = datetime.now(timezone.utc)
    with Session() as session:
        source = Source(name="selective-reapproval", s3_bucket="source", aws_region="us-east-1",
                        destination_bucket="destination")
        _align_test_source(source)
        settings = RuntimeSettings(id=1, max_throughput_mbps=1100,
                                   dynamic_restore_max_slots=2)
        session.add_all([source, settings]); session.flush()
        run = DynamicPipelineRun(source_id=source.id, status="SCHEDULED",
                                 scheduled_restores=True, restore_horizon_waves=3,
                                 restore_days=3, restore_tier="BULK")
        session.add(run); session.flush()
        wave = Wave(source_id=source.id, name="wave", max_bytes=200, restore_days=3,
                    restore_tier="BULK", status="RESTORE_REAPPROVAL_REQUIRED",
                    restore_reapproval_required=True,
                    restore_reapproval_reason="expired", restore_reapproval_detected_at=now,
                    pipeline_run_id=run.id, planned_restore_at=now,
                    predicted_restore_first_seconds=48 * 3600,
                    predicted_transfer_seconds=3600)
        session.add(wave); session.flush()
        done = ObjectRecord(source_id=source.id, wave_id=wave.id, object_key="done.bin",
                            size_bytes=100, state=ObjectState.TRANSFERRED, transferred_at=now)
        affected = ObjectRecord(source_id=source.id, wave_id=wave.id, object_key="resume.bin",
                                size_bytes=100, state=ObjectState.RESTORE_REQUESTED,
                                restored_at=now - timedelta(days=3),
                                restore_expires_at=now - timedelta(seconds=1),
                                multipart_upload_id="upload-1", multipart_part_size=64,
                                transfer_progress_bytes=64)
        session.add_all([done, affected]); session.flush()
        done_item = TransferQueueItem(source_id=source.id, wave_id=wave.id, object_id=done.id,
                                      size_bytes=100, state=TransferQueueState.TRANSFERRED,
                                      transferred_at=now)
        affected_item = TransferQueueItem(source_id=source.id, wave_id=wave.id,
                                          object_id=affected.id, size_bytes=100,
                                          state=TransferQueueState.REAPPROVAL_REQUIRED)
        stale_dispatch = Task(wave_id=wave.id, kind="TRANSFER_CONTINUOUS")
        historic_submission = Task(wave_id=wave.id, kind="SUBMIT_BATCH_RESTORE",
                                   state=TaskState.SUCCEEDED)
        session.add_all([done_item, affected_item, stale_dispatch, historic_submission, MultipartCheckpointPart(
            object_id=affected.id, part_number=1, etag="etag", size_bytes=64,
            checksum_sha256="sha",
        )]); session.commit()

        result = reprocess_wave(
            wave.id,
            WaveReprocessRequest(approve_new_restore=True),
            session,
        )

        session.refresh(done); session.refresh(affected)
        session.refresh(done_item); session.refresh(affected_item); session.refresh(stale_dispatch); session.refresh(wave)
        assert result["affected_objects"] == 1
        assert done.state == ObjectState.TRANSFERRED
        assert done_item.state == TransferQueueState.TRANSFERRED
        assert affected.state == ObjectState.WAVE_ASSIGNED
        assert affected.multipart_upload_id == "upload-1"
        assert affected.transfer_progress_bytes == 64
        assert affected_item.state == TransferQueueState.CANCELLED
        assert stale_dispatch.state == TaskState.CANCELLED
        assert wave.status == "RESTORE_SCHEDULED"
        assert session.scalar(select(func.count(Task.id)).where(
            Task.wave_id == wave.id, Task.kind == "SUBMIT_BATCH_RESTORE",
            Task.state.in_([TaskState.READY, TaskState.RUNNING]),
        )) == 0
        assert session.scalar(select(func.count(ObjectRecord.id)).where(
            ObjectRecord.wave_id == wave.id,
            ObjectRecord.state == ObjectState.WAVE_ASSIGNED,
        )) == 1

        # A repeated operator request cannot create a second approved retry.
        with pytest.raises(HTTPException, match="No unfinished object requires restore reprocessing"):
            reprocess_wave(
                wave.id,
                WaveReprocessRequest(approve_new_restore=True),
                session,
            )
        assert session.scalar(select(func.count(Task.id)).where(
            Task.wave_id == wave.id, Task.kind == "SUBMIT_BATCH_RESTORE",
            Task.state.in_([TaskState.READY, TaskState.RUNNING]),
        )) == 0

        # The dynamic scheduler, rather than the approval endpoint, owns the
        # actual paid submission.
        # SQLite returns persisted timestamps without timezone information.
        assert release_dynamic_restore_horizon(session, settings, now=now.replace(tzinfo=None)) == 1
        assert session.scalar(select(func.count(Task.id)).where(
            Task.wave_id == wave.id, Task.kind == "SUBMIT_BATCH_RESTORE",
            Task.state.in_([TaskState.READY, TaskState.RUNNING]),
        )) == 1

        # Once HeadObject makes the selectively restored object available,
        # its durable queue identity and OCI checkpoint resume in place.
        affected.state = ObjectState.RESTORED
        affected.restored_at = now
        affected.restore_expires_at = now + timedelta(days=1)
        assert enqueue_available_transfer_objects(session, wave, now) == 1
        assert affected_item.state == TransferQueueState.MULTIPART_RESUME
        assert affected_item.id == session.scalar(select(TransferQueueItem.id).where(
            TransferQueueItem.object_id == affected.id
        ))


def test_reprocess_preview_returns_only_the_paid_restore_scope():
    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine)
    with Session() as session:
        source = Source(name="reprocess-preview", s3_bucket="source", aws_region="us-east-1",
                        destination_bucket="destination")
        session.add(source); session.flush()
        wave = Wave(source_id=source.id, name="wave", max_bytes=300, restore_days=3,
                    restore_tier="BULK", status="RESTORE_REAPPROVAL_REQUIRED",
                    restore_reapproval_required=True)
        session.add(wave); session.flush()
        completed = ObjectRecord(source_id=source.id, wave_id=wave.id, object_key="done",
                                 size_bytes=100, state=ObjectState.TRANSFERRED)
        expired = ObjectRecord(source_id=source.id, wave_id=wave.id, object_key="expired",
                               size_bytes=200, state=ObjectState.RESTORE_REQUESTED)
        session.add_all([completed, expired]); session.flush()
        session.add(TransferQueueItem(source_id=source.id, wave_id=wave.id, object_id=expired.id,
                                      size_bytes=200, state=TransferQueueState.REAPPROVAL_REQUIRED))
        session.commit()

        preview = reprocess_preview(wave.id, session)

        assert preview == {
            "wave_id": wave.id, "status": "RESTORE_REAPPROVAL_REQUIRED",
            "requires_approval": True, "affected_objects": 1,
            "affected_bytes": 200, "reason": None,
            "single_wave_validation_available": False,
            "single_wave_validation_blockers": [
                "Only import-driven continuous pipelines support isolated validation",
                "Only a failed restore submission can start isolated validation",
            ],
            "single_wave_validation_required": False,
        }


def test_transfer_queue_keeps_restore_lifecycle_distinct_from_worker_task_state():
    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine)
    with Session() as session:
        source = Source(id=423, name="restore-state", s3_bucket="source", aws_region="us-east-1", destination_bucket="destination")
        planned = datetime.now(timezone.utc) + timedelta(hours=1)
        wave = Wave(id=424, source_id=source.id, name="wave-424", max_bytes=1024, restore_days=1, restore_tier="BULK", status="RESTORING", planned_restore_at=planned)
        task = Task(id=425, wave_id=wave.id, kind="POLL_RESTORE", state=TaskState.READY,
                    available_at=datetime.now(timezone.utc))
        session.add_all([source, wave, task]); session.commit()

        queued = transfer_queue(session)["waves"]
        assert queued[0]["task_state"] == TaskState.READY
        assert queued[0]["operational_state"] == "RESTORING"
        assert queued[0]["operational_state_since"] is not None
        assert queued[0]["operational_state_elapsed_seconds"] is not None
        assert queued[0]["planned_restore_at"].replace(tzinfo=timezone.utc) == planned


def test_transfer_queue_clock_does_not_follow_current_object_or_task():
    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine)
    now = datetime.now(timezone.utc)
    with Session() as session:
        source = Source(name="clock-source", s3_bucket="source", aws_region="us-east-1", destination_bucket="destination")
        session.add(source); session.flush()
        wave = Wave(source_id=source.id, name="clock-wave", max_bytes=1000, restore_days=1,
                    restore_tier="BULK", status="TRANSFER_DRAINING", transfer_observed_started_at=now-timedelta(days=4))
        session.add(wave); session.flush()
        session.add(Task(wave_id=wave.id, kind="TRANSFER_CONTINUOUS", state=TaskState.READY, available_at=now))
        obj = ObjectRecord(source_id=source.id, wave_id=wave.id, object_key="current", size_bytes=100,
                           state=ObjectState.TRANSFERRING, transfer_started_at=now-timedelta(seconds=17))
        session.add(obj); session.commit()
        first = transfer_queue(session)["waves"][0]
        assert first["operational_state_elapsed_seconds"] >= 4*86400
        obj.state=ObjectState.TRANSFERRED
        session.commit()
        second = transfer_queue(session)["waves"][0]
        assert second["operational_state_since"] == first["operational_state_since"]
        wave.transfer_observed_started_at=None
        session.commit()
        missing = transfer_queue(session)["waves"][0]
        assert missing["operational_state_since"] is None
        assert missing["operational_state_elapsed_seconds"] is None


def test_transfer_queue_exposes_byte_and_file_progress_with_state_history():
    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine)
    now = datetime.now(timezone.utc)
    with Session() as session:
        source = Source(id=930, name="progress-source", s3_bucket="source", aws_region="us-east-1", destination_bucket="destination")
        wave = Wave(id=931, source_id=source.id, name="progress-wave", max_bytes=1000,
                    restore_days=1, restore_tier="BULK", status="RESTORING")
        task = Task(id=932, wave_id=wave.id, kind="POLL_RESTORE", state=TaskState.READY,
                    available_at=now)
        session.add_all([source, wave, task])
        session.add_all([
            ObjectRecord(id=933, source_id=source.id, wave_id=wave.id, object_key="restored",
                         size_bytes=100, state=ObjectState.RESTORED,
                         restore_requested_at=now - timedelta(minutes=8), restored_at=now - timedelta(minutes=5)),
            ObjectRecord(id=934, source_id=source.id, wave_id=wave.id, object_key="transferred",
                         size_bytes=200, state=ObjectState.TRANSFERRED,
                         restore_requested_at=now - timedelta(minutes=8), restored_at=now - timedelta(minutes=5)),
            ObjectRecord(id=935, source_id=source.id, wave_id=wave.id, object_key="pending",
                         size_bytes=700, state=ObjectState.RESTORING,
                         restore_requested_at=now - timedelta(minutes=8)),
            Event(wave_id=wave.id, source_id=source.id, kind="BATCH_RESTORE_SUBMITTED",
                  message="submitted", created_at=now - timedelta(minutes=8)),
            Event(wave_id=wave.id, source_id=source.id, kind="RESTORE_REQUEST_ACCEPTED",
                  message="accepted", created_at=now - timedelta(minutes=7)),
        ])
        session.commit()

        queued = transfer_queue(session)["waves"][0]
        assert queued["total_files"] == 3
        assert queued["total_bytes"] == 1000
        assert queued["restored_files"] == 2
        assert queued["restored_bytes"] == 300
        assert queued["transferred_files"] == 1
        assert queued["transferred_bytes"] == 200
        assert queued["failed_files"] == queued["failed_bytes"] == 0
        assert [entry["state"] for entry in queued["state_history"]] == [
            "RESTORE REQUESTED", "RESTORE ACCEPTED", "RESTORING"
        ]
        assert queued["state_history"][-1]["current"] is True

        # Failures are current object outcomes, not Batch attempt counters.
        session.add_all([
            ObjectRecord(source_id=source.id, wave_id=wave.id, object_key="failed",
                         size_bytes=17, state=ObjectState.FAILED),
            ObjectRecord(source_id=source.id, wave_id=wave.id, object_key="failed-empty",
                         size_bytes=0, state=ObjectState.FAILED),
            ObjectRecord(source_id=source.id, object_key="outside-wave",
                         size_bytes=9999, state=ObjectState.FAILED),
        ])
        session.commit()
        queued = transfer_queue(session)["waves"][0]
        assert queued["failed_files"] == 2
        assert queued["failed_bytes"] == 17
        assert queued["total_files"] == 5
        assert queued["total_bytes"] == 1017
        assert queued["transferred_files"] == 1


def test_transfer_queue_omits_completed_wave_even_with_stale_ready_task():
    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine)
    with Session() as session:
        source = Source(name="history-only", s3_bucket="source", aws_region="us-east-1",
                        destination_bucket="destination")
        session.add(source); session.flush()
        wave = Wave(source_id=source.id, name="completed", max_bytes=1, restore_days=1,
                    restore_tier="BULK", status="COMPLETED")
        session.add(wave); session.flush()
        session.add(Task(wave_id=wave.id, kind="TRANSFER_CONTINUOUS", state=TaskState.READY,
                         available_at=datetime.now(timezone.utc)))
        session.commit()
        assert transfer_queue(session)["waves"] == []


def test_transfer_queue_exposes_source_scoped_raiju_lane_not_an_active_wave_owner():
    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine)
    with Session() as session:
        source = Source(id=426, name="lane-source", s3_bucket="source", aws_region="us-east-1", destination_bucket="destination")
        first = Wave(id=427, source_id=source.id, name="restore-a", max_bytes=1024, restore_days=1,
                     restore_tier="BULK", status="RESTORING", active_transfer_workers=3)
        second = Wave(id=428, source_id=source.id, name="restore-b", max_bytes=1024, restore_days=1,
                      restore_tier="BULK", status="RESTORING", active_transfer_workers=4)
        first_object = ObjectRecord(id=429, source_id=source.id, wave_id=first.id, object_key="a.bin",
                                    size_bytes=100, state=ObjectState.TRANSFERRING,
                                    transfer_progress_bytes=25, transfer_rate_mbps=11)
        second_object = ObjectRecord(id=430, source_id=source.id, wave_id=second.id, object_key="b.bin",
                                     size_bytes=200, state=ObjectState.TRANSFERRING,
                                     transfer_progress_bytes=50, transfer_rate_mbps=12)
        session.add_all([source, first, second, first_object, second_object])
        session.add_all([
            TransferQueueItem(id=431, source_id=source.id, wave_id=first.id, object_id=first_object.id,
                              size_bytes=100, state=TransferQueueState.LEASED),
            TransferQueueItem(id=432, source_id=source.id, wave_id=second.id, object_id=second_object.id,
                              size_bytes=200, state=TransferQueueState.LEASED),
        ])
        session.commit()

        lane = transfer_queue(session)["continuous_lane"]

        assert lane["worker_capacity"] == 5
        assert lane["idle_workers"] == 3
        assert lane["copying_sources"] == [dict(project_name=None, source_id=426,
                                               source_name="lane-source", files=2)]
        assert lane["active_items"] == 2
        assert lane["active_bytes"] == 300
        assert lane["reserved_items"] == 0
        assert lane["reserved_bytes"] == 0
        assert lane["reference_mbps"] == 23
        assert lane["reference_mbps_basis"] == "ACTIVE_SNAPSHOT"
        assert [(worker["wave_id"], worker["object_key"]) for worker in lane["workers"]] == [
            (first.id, "a.bin"), (second.id, "b.bin"),
        ]


def test_adaptive_restore_capacity_keeps_cold_source_at_two_slots_without_lane_evidence():
    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine)
    with Session() as session:
        source = Source(id=992, name="slot-ceiling", s3_bucket="source", aws_region="us-east-1", destination_bucket="destination")
        run = DynamicPipelineRun(id=993, source_id=source.id, scheduled_restores=True, restore_days=7, restore_tier="BULK")
        settings = RuntimeSettings(id=1, dynamic_restore_max_slots=3)
        session.add_all([source, run, settings])
        session.add_all([
            Wave(id=994 + index, source_id=source.id, pipeline_run_id=run.id,
                 name=f"completed-{index}", max_bytes=1, restore_days=7,
                 restore_tier="BULK", status="COMPLETED", predicted_transfer_seconds=3600)
            for index in range(3)
        ])
        session.flush()
        assert adaptive_restore_slot_limit(session, run, settings) == 2


def test_adaptive_restore_capacity_does_not_double_count_released_backlog(monkeypatch):
    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine)
    with Session() as session:
        source = Source(name="released-stock", s3_bucket="source", aws_region="us-east-1",
                        destination_bucket="destination")
        session.add(source); session.flush()
        run = DynamicPipelineRun(source_id=source.id, scheduled_restores=True,
                                 restore_days=7, restore_tier="BULK")
        settings = RuntimeSettings(id=1, dynamic_restore_max_slots=3,
                                   continuous_transfer_target_buffer_seconds=3 * 3600)
        session.add_all([run, settings]); session.flush()
        wave = Wave(source_id=source.id, pipeline_run_id=run.id, name="active", max_bytes=10 * 10**12,
                    restore_days=7, restore_tier="BULK", status="RESTORING")
        session.add(wave); session.flush()
        session.add(ObjectRecord(source_id=source.id, wave_id=wave.id, object_key="released.bin",
                                 size_bytes=10 * 10**12, state=ObjectState.RESTORED))
        session.flush()
        monkeypatch.setattr("app.main.continuous_lane_capacity_profile", lambda *_args: {
            "samples": 1, "effective_mbps": 1000, "basis": "TEST"
        })
        monkeypatch.setattr("app.main.continuous_lane_backlog_seconds", lambda *_args: 30 * 3600)
        assert adaptive_restore_slot_limit(session, run, settings) == 3


def test_observed_restore_forecast_learns_p75_but_keeps_service_ceiling():
    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine)
    requested = datetime(2026, 9, 10, tzinfo=timezone.utc)
    with Session() as session:
        source = Source(name="restore-history", s3_bucket="source", aws_region="us-east-1",
                        destination_bucket="destination")
        session.add(source); session.flush()
        for index, complete_hours in enumerate((39, 42), start=1):
            wave = Wave(source_id=source.id, name=f"wave-{index}", max_bytes=2,
                        restore_days=7, restore_tier="BULK", status="RESTORED")
            session.add(wave); session.flush()
            session.add_all([
                ObjectRecord(source_id=source.id, wave_id=wave.id, object_key=f"{index}-first",
                             size_bytes=1, state=ObjectState.RESTORED,
                             restore_requested_at=requested,
                             restored_at=requested + timedelta(hours=37 + index)),
                ObjectRecord(source_id=source.id, wave_id=wave.id, object_key=f"{index}-last",
                             size_bytes=1, state=ObjectState.RESTORED,
                             restore_requested_at=requested,
                             restored_at=requested + timedelta(hours=complete_hours)),
            ])
        session.flush()
        first, complete, samples = observed_restore_forecast_seconds(
            session, source.id, "BULK"
        )
        assert samples == 2
        assert first == 39 * 3600
        assert complete == 42 * 3600
        assert complete <= restore_forecast_seconds("BULK")[1]


def test_failed_dynamic_wave_stops_future_restore_releases():
    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine)
    initial = datetime(2026, 8, 25, 12, 0, tzinfo=timezone.utc)
    with Session() as session:
        source = Source(id=984, name="stop-on-failure", s3_bucket="source", aws_region="us-east-1", destination_bucket="destination")
        settings = RuntimeSettings(id=1, dynamic_restore_horizon_waves=2)
        run = DynamicPipelineRun(id=985, source_id=source.id, scheduled_restores=True, restore_horizon_waves=2)
        failed = Wave(id=986, source_id=source.id, pipeline_run_id=run.id, name="wave-001", max_bytes=1,
                      restore_days=1, restore_tier="BULK", status="FAILED", planner_mode="DYNAMIC",
                      planned_restore_at=initial, planned_transfer_start_at=initial + timedelta(hours=48))
        future = Wave(id=987, source_id=source.id, pipeline_run_id=run.id, name="wave-002", max_bytes=1,
                      restore_days=1, restore_tier="BULK", status="RESTORE_SCHEDULED", planner_mode="DYNAMIC",
                      planned_restore_at=initial, planned_transfer_start_at=initial + timedelta(hours=49))
        session.add_all([source, settings, run, failed, future]); session.flush()
        assert refresh_dynamic_pipeline_run(session, run) == "NEEDS_ATTENTION"
        assert release_dynamic_restore_horizon(session, settings, now=initial + timedelta(days=3)) == 0
        assert session.scalar(select(Task.id).where(Task.wave_id == future.id, Task.kind == "SUBMIT_BATCH_RESTORE")) is None


def test_permanent_restore_submission_failure_halts_pipeline_and_cancels_queued_siblings():
    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine)
    with Session() as session:
        source = Source(id=1084, name="halt-on-control-bucket-error", s3_bucket="source",
                        aws_region="us-east-1", destination_bucket="destination")
        run = DynamicPipelineRun(id=1085, source_id=source.id, status="SCHEDULED", scheduled_restores=True)
        failed = Wave(id=1086, source_id=source.id, pipeline_run_id=run.id, name="wave-001", max_bytes=1,
                      restore_days=7, restore_tier="BULK", status="RESTORE_REQUESTED")
        queued = Wave(id=1087, source_id=source.id, pipeline_run_id=run.id, name="wave-002", max_bytes=1,
                      restore_days=7, restore_tier="BULK", status="RESTORE_SCHEDULED")
        failed_task = Task(id=1088, wave_id=failed.id, kind="SUBMIT_BATCH_RESTORE", state=TaskState.RUNNING)
        queued_task = Task(id=1089, wave_id=queued.id, kind="SUBMIT_BATCH_RESTORE", state=TaskState.READY)
        session.add_all([source, run, failed, queued, failed_task, queued_task]); session.commit()

        real_worker.fail_permanently(
            session, failed_task,
            "Restore preflight failed: RuntimeError: Control bucket region mismatch",
        )

        assert session.get(DynamicPipelineRun, run.id).status == "NEEDS_ATTENTION"
        assert session.get(Task, queued_task.id).state == TaskState.CANCELLED
        assert session.scalar(select(Event.id).where(
            Event.kind == "DYNAMIC_PIPELINE_HALTED", Event.wave_id == failed.id,
        )) is not None


def test_import_pipeline_releases_only_one_bootstrap_restore_before_preflight_succeeds():
    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine)
    initial = datetime(2026, 8, 25, 12, 0, tzinfo=timezone.utc)
    with Session() as session:
        source = Source(id=1090, name="import-bootstrap-gate", s3_bucket="source",
                        aws_region="us-east-1", destination_bucket="destination")
        settings = RuntimeSettings(id=1, dynamic_restore_max_slots=2)
        run = DynamicPipelineRun(
            id=1091, source_id=source.id, planner_version=IMPORT_PIPELINE_PLANNER_VERSION,
            status="SCHEDULED", scheduled_restores=True, restore_horizon_waves=3,
            restore_days=7, restore_tier="BULK",
        )
        waves = [
            Wave(id=1092 + index, source_id=source.id, pipeline_run_id=run.id, name=f"wave-{index + 1}",
                 max_bytes=1, restore_days=7, restore_tier="BULK", status="RESTORE_SCHEDULED",
                 planner_mode="IMPORT_PIPELINE", planned_restore_at=initial,
                 planned_transfer_start_at=initial + timedelta(hours=48),
                 predicted_restore_first_seconds=48 * 3600, predicted_transfer_seconds=3600)
            for index in range(2)
        ]
        session.add_all([source, settings, run, *waves]); session.flush()
        session.add_all([
            ObjectRecord(id=1094 + index, source_id=source.id, wave_id=wave.id,
                         object_key=f"archive-{index}.bin", size_bytes=1,
                         state=ObjectState.WAVE_ASSIGNED)
            for index, wave in enumerate(waves)
        ])
        session.flush()

        assert release_dynamic_restore_horizon(session, settings, now=initial) == 1
        released = list(session.scalars(select(Task.wave_id).where(
            Task.kind == "SUBMIT_BATCH_RESTORE", Task.state == TaskState.READY,
        )))
        assert released == [waves[0].id]


def test_long_restore_polling_heartbeats_its_lease_and_checkpoints_progress():
    worker = Path("app/real_worker.py").read_text(encoding="utf-8")
    assert "def task_lease_heartbeat" in worker
    assert "Task.worker_id == WORKER_ID" in worker
    assert "progress_callback=progress" in worker
    assert "persist_poll_progress({key:base[key]+metrics.get(key,0) for key in base}, ready)" in worker
    assert "RESTORE_POLL_HEAD_BATCH_SIZE = 1_000" in worker
    assert "wave.last_availability_poll_objects" in worker


def test_restore_completion_evidence_is_idempotent_and_request_metrics_are_durable():
    worker = Path("app/real_worker.py").read_text(encoding="utf-8")
    source = Path("app/main.py").read_text(encoding="utf-8")
    poll = worker[worker.index("def poll_restore"):worker.index("\n\nDIRECT_SHA_LIMIT")]
    assert "for current_attempt in attempts:" in poll
    assert "if not reread_pending and current_attempt.completed_at is not None and current_attempt.report_manifest_key is not None:" in poll
    assert "restore_result_diagnostics(session, current_attempt.id)" in poll
    assert "RestoreAlreadyInProgress" in source
    assert "current_attempt.batch_describe_requests" in poll
    assert "current_attempt.completion_report_list_requests" in poll
    assert "completion_report_get_requests" in source
    assert "attempt and attempt.job_id and not attempt.failure_summary" in worker
    assert "/api/waves/{wave_id}/retry-restore-evidence" in source


def test_aws_error_summary_exposes_only_status_and_code():
    error = type("ClientError", (Exception,), {"response": {"ResponseMetadata": {"HTTPStatusCode": 403}, "Error": {"Code": "AccessDenied", "Message": "sensitive detail"}}})()
    assert safe_aws_error_summary(error) == "ClientError (403 AccessDenied)"


def test_oci_error_summary_excludes_request_details():
    error = type("ServiceError", (Exception,), {"status": 404, "code": "NotAuthorizedOrNotFound", "message": "secret OCID must stay private"})()
    assert safe_oci_error_summary(error) == "ServiceError (404 NotAuthorizedOrNotFound)"


def test_aws_secret_validation_summary_keeps_schema_detail_without_secret_content():
    assert safe_aws_secret_validation_summary(ValueError("Missing or empty field(s): control_bucket")) == "Missing or empty field(s): control_bucket"
    assert safe_aws_secret_validation_summary(ValueError("Unknown private_endpoint field(s): token")) == "private_endpoint contains unsupported field names"
    assert safe_aws_secret_validation_summary(ValueError("bootstrap_secret_access_key=do-not-store")) == "Secret content does not match the supported AWS connection schema"


def test_restore_queue_contract_exposes_durable_batch_wait_details_only():
    now = datetime(2026, 8, 17, 12, 0, tzinfo=timezone.utc)
    wave = type("Wave", (), {"batch_job_id": "job-123", "batch_job_status": "Preparing", "status": "RESTORING", "last_poll_at": now, "poll_count": 3})()
    task = type("Task", (), {"kind": "POLL_RESTORE", "state": TaskState.READY, "available_at": now, "created_at": datetime(2026, 8, 17, 11, 30, tzinfo=timezone.utc), "error": "Batch job status is Preparing"})()
    detail = restore_queue_details(wave, task, now)
    assert detail["batch_job_id"] == "job-123"
    assert detail["batch_status"] == "Preparing"
    assert detail["poll_count"] == 3
    assert detail["waiting_seconds"] == 1800
    assert detail["next_attempt_at"] == now


def test_batch_progress_checkpoints_before_completion_and_ignores_stale_lower_counts():
    attempt = SimpleNamespace(job_status=None, succeeded_objects=0, failed_objects=0)
    real_worker.checkpoint_batch_describe_progress(attempt, {
        "Status": "Active",
        "ProgressSummary": {"NumberOfTasksSucceeded": 4, "NumberOfTasksFailed": 1},
    })
    assert (attempt.job_status, attempt.succeeded_objects, attempt.failed_objects) == ("Active", 4, 1)
    real_worker.checkpoint_batch_describe_progress(attempt, {
        "Status": "Active",
        "ProgressSummary": {"NumberOfTasksSucceeded": 3, "NumberOfTasksFailed": 0},
    })
    assert (attempt.succeeded_objects, attempt.failed_objects) == (4, 1)


def test_restore_queue_batch_progress_excludes_superseded_attempts():
    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine)
    with Session() as session:
        source = Source(name="batch-progress-source", s3_bucket="bucket", aws_region="us-east-1",
                        destination_bucket="destination")
        session.add(source)
        session.flush()
        wave = Wave(source_id=source.id, name="batch-progress-wave", max_bytes=1024,
                    restore_days=1, restore_tier="BULK", status="RESTORE_REQUESTED")
        session.add(wave)
        session.flush()
        old = RestoreAttempt(wave_id=wave.id, aws_region="us-east-1", job_id="old-job",
                             expected_objects=10, succeeded_objects=10)
        current = RestoreAttempt(wave_id=wave.id, aws_region="us-east-1", job_id="current-job",
                                 job_status="Active", expected_objects=1, succeeded_objects=0,
                                 failed_objects=0, batch_describe_requests=2)
        session.add_all([old, current])
        session.flush()
        session.add(ObjectRecord(source_id=source.id, wave_id=wave.id, restore_attempt_id=current.id,
                                 object_key="archive.bin", size_bytes=1024,
                                 storage_class="GLACIER", state=ObjectState.RESTORE_REQUESTED))
        task = Task(wave_id=wave.id, kind="POLL_RESTORE", state=TaskState.RUNNING)
        session.add(task)
        session.commit()

        detail = restore_queue_details(wave, task, datetime.now(timezone.utc), session=session)
        assert detail["batch_progress"] == {
            "jobs": 1, "expected": 1, "succeeded": 0, "failed": 0, "reports": 0,
        }
        assert detail["batch_evidence_polling"]["describe_requests"] == 2


def test_restore_availability_polling_starts_at_two_hours_then_converges_to_thirty_minutes():
    accepted = datetime(2026, 8, 17, 12, 0, tzinfo=timezone.utc)
    assert restore_availability_poll_delay_seconds(accepted, accepted, "BULK") == 7200
    assert restore_availability_poll_delay_seconds(accepted, accepted + timedelta(hours=24), "BULK") == 3600
    assert restore_availability_poll_delay_seconds(accepted, accepted + timedelta(hours=36), "BULK") == 1800
    assert restore_availability_poll_delay_seconds(accepted, accepted + timedelta(hours=2), "BULK", partial_availability=True) == 1800
    assert restore_availability_poll_delay_seconds(accepted, accepted + timedelta(hours=2), "BULK", partial_availability=True, transfer_strategy="AS_OBJECTS_AVAILABLE") == 300
    assert restore_availability_poll_delay_seconds(accepted, accepted + timedelta(hours=2), "BULK", partial_availability=True, transfer_strategy="AS_OBJECTS_AVAILABLE", pending_objects=999) == 300
    assert restore_availability_poll_delay_seconds(accepted, accepted + timedelta(hours=2), "BULK", partial_availability=True, transfer_strategy="AS_OBJECTS_AVAILABLE", pending_objects=1_000) == 600
    assert restore_availability_poll_delay_seconds(accepted, accepted + timedelta(hours=2), "BULK", partial_availability=True, transfer_strategy="AS_OBJECTS_AVAILABLE", pending_objects=3_906) == 600
    assert restore_availability_poll_delay_seconds(accepted, accepted + timedelta(hours=2), "BULK", partial_availability=True, transfer_strategy="AS_OBJECTS_AVAILABLE", pending_objects=5_001) == 600
    assert restore_availability_poll_delay_seconds(accepted, accepted + timedelta(hours=2), "BULK", partial_availability=True, transfer_strategy="AS_OBJECTS_AVAILABLE", pending_objects=50_001) == 900


def test_restore_polling_uses_raijin_prediction_without_losing_safety_guard():
    accepted = datetime(2026, 9, 20, 0, 0, tzinfo=timezone.utc)
    assert restore_availability_poll_delay_seconds(
        accepted, accepted + timedelta(hours=12), "BULK",
        predicted_first_seconds=36 * 3600,
    ) == 12 * 3600
    assert restore_availability_poll_delay_seconds(
        accepted, accepted + timedelta(hours=31), "BULK",
        predicted_first_seconds=36 * 3600,
    ) == 3600
    assert restore_availability_poll_delay_seconds(
        accepted, accepted + timedelta(hours=33), "BULK",
        predicted_first_seconds=36 * 3600,
    ) == 1800
    assert restore_availability_poll_delay_seconds(
        accepted, accepted + timedelta(hours=1), "STANDARD",
        predicted_first_seconds=8 * 3600,
    ) == 4 * 3600
    assert restore_availability_poll_delay_seconds(
        accepted, accepted + timedelta(hours=1), "STANDARD",
        partial_availability=True, transfer_strategy="AS_OBJECTS_AVAILABLE",
        pending_objects=10, predicted_first_seconds=8 * 3600,
    ) == 5 * 60


def test_restore_polling_lands_on_the_predictive_guard_boundary():
    accepted = datetime(2026, 9, 20, 0, 0, tzinfo=timezone.utc)
    # First availability is predicted at 38h and the BULK guard starts at 32h.
    # The last early checkpoint lands on that boundary instead of overshooting.
    assert restore_availability_poll_delay_seconds(
        accepted, accepted + timedelta(hours=24), "BULK",
        predicted_first_seconds=38 * 3600,
    ) == 8 * 3600


def test_overdue_restore_without_a_head_hit_emits_one_alert_and_reforecasts_future_work():
    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine)
    now = datetime.now(timezone.utc)
    with Session() as session:
        source = Source(name="overdue-restore", s3_bucket="source", aws_region="us-east-1",
                        destination_bucket="destination")
        settings = RuntimeSettings()
        wave = Wave(source=source, name="wave", max_bytes=1, restore_days=1,
                    restore_tier="BULK", status="RESTORING",
                    predicted_restore_complete_seconds=48 * 3600)
        session.add_all([source, settings, wave]); session.flush()
        attempt = RestoreAttempt(wave_id=wave.id, job_id="job", aws_region="us-east-1",
                                 expected_objects=10, created_at=now - timedelta(hours=49))
        session.add(attempt); session.commit()
        assert real_worker.record_restore_forecast_delay(session, settings, wave, attempt, 10, 0) is True
        evidence = session.scalar(select(Event).where(Event.wave_id == wave.id,
                                                        Event.kind == "RESTORE_FORECAST_DELAYED"))
        assert "No HeadObject restore availability" in evidence.message
        assert "submission was not changed" in evidence.message
        assert real_worker.record_restore_forecast_delay(session, settings, wave, attempt, 10, 0) is False


def test_aws_connection_secret_rejects_legacy_and_operational_fields():
    payload = {
        "schema_version": AWS_CONNECTION_SCHEMA_VERSION,
        "aws_account_id": "123456789012", "access_key_id": "AKIAEXAMPLE", "secret_access_key": "secret",
    }
    assert parse_aws_connection_payload(__import__("json").dumps(payload))["aws_account_id"] == "123456789012"
    payload["control_bucket"] = "old-control-bucket"
    with pytest.raises(ValueError, match="Obsolete or unsupported"):
        parse_aws_connection_payload(__import__("json").dumps(payload))
    payload.pop("control_bucket")
    payload["schema_version"] = 1
    with pytest.raises(ValueError, match="Expected schema_version 2"):
        parse_aws_connection_payload(__import__("json").dumps(payload))


def test_aws_connection_secret_v2_keeps_only_credentials_and_uses_vault_name_externally():
    payload = {
        "schema_version": 2, "aws_account_id": "123456789012", "access_key_id": "AKIAEXAMPLE",
        "secret_access_key": "secret",
    }
    parsed = parse_aws_connection_payload(__import__("json").dumps(payload))

    assert set(parsed) == {"schema_version", "aws_account_id", "access_key_id", "secret_access_key"}
    assert parsed["access_key_id"] == "AKIAEXAMPLE"
    assert parsed["secret_access_key"] == "secret"


def test_aws_connection_secret_rejects_v1_private_endpoint_fields():
    payload = {
        "schema_version": 2, "aws_account_id": "123456789012",
        "access_key_id": "AKIAEXAMPLE", "secret_access_key": "secret",
        "private_endpoint": {"s3_endpoint_url": "https://example.internal"},
    }
    with pytest.raises(ValueError, match="Obsolete or unsupported"):
        parse_aws_connection_payload(__import__("json").dumps(payload))


def test_aws_connection_secret_credentials_only_remains_compatible():
    payload = {"schema_version": 2, "aws_account_id": "123456789012",
               "access_key_id": "AKIAEXAMPLE", "secret_access_key": "secret"}
    assert parse_aws_connection_payload(__import__("json").dumps(payload)) == payload


def test_aws_connection_registration_uses_vault_name_and_no_v1_profile(tmp_path, monkeypatch):
    import app.main as module
    engine = create_engine(f"sqlite+pysqlite:///{tmp_path / 'credentials-only.db'}")
    Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine)
    secret_ocid = "ocid1.vaultsecret.oc1..credentialsonly"
    secret = {"schema_version": 2, "aws_account_id": "123456789012",
              "access_key_id": "AKIAEXAMPLE", "secret_access_key": "secret"}
    monkeypatch.setattr(module, "aws_secret_payload", lambda _ocid: secret)
    monkeypatch.setattr(module, "record_event", lambda *_args, **_kwargs: None)
    with Session() as session:
        session.add(module.AwsSecretCache(secret_ocid=secret_ocid, name="Bioinfo",
                                          compartment_id="ocid1.compartment.oc1..test", valid=True))
        session.commit()
        result = module.create_aws_connection(module.AwsConnectionCreate(secret_ocid=secret_ocid), session)
        connection = session.get(AwsConnection, result["id"])
        assert connection.label == "Bioinfo"
        assert connection.default_region == ""
        assert connection.control_bucket == ""
        assert connection.migration_role_arn == ""
        assert connection.regions == []


def test_archived_connection_releases_reused_secret_for_new_identity(tmp_path, monkeypatch):
    import app.main as module
    engine = create_engine(f"sqlite+pysqlite:///{tmp_path / 'secret-reuse.db'}")
    Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine)
    secret_ocid = "ocid1.vaultsecret.oc1..reusedlocalbucket"
    secret = {"schema_version": 2, "aws_account_id": "222222222222",
              "access_key_id": "AKIAREPLACEMENT", "secret_access_key": "secret"}
    monkeypatch.setattr(module, "aws_secret_payload", lambda _ocid: secret)
    monkeypatch.setattr(module, "record_event", lambda *_args, **_kwargs: None)
    with Session() as session:
        old = AwsConnection(
            label="Old", secret_ocid=secret_ocid, aws_account_id="111111111111",
            default_region="us-east-1", control_bucket="old-control-bucket",
            archived_at=module.utcnow(),
        )
        session.add_all([
            old,
            module.AwsSecretCache(secret_ocid=secret_ocid, name="reused",
                                  compartment_id="ocid1.compartment.oc1..test", valid=True),
        ])
        session.commit()

        result = module.create_aws_connection(
            module.AwsConnectionCreate(secret_ocid=secret_ocid, label="Replacement"), session,
        )

        session.refresh(old)
        assert old.secret_ocid.startswith("retired-secret://aws-connection/")
        replacement = session.get(AwsConnection, result["id"])
        assert replacement.secret_ocid == secret_ocid
        assert replacement.aws_account_id == "222222222222"


def test_oci_secret_discovery_uses_the_vaultsecret_resource_type():
    assert OCI_VAULT_SECRET_SEARCH_QUERY == "query vaultsecret resources"


def test_legacy_source_adoption_requires_a_concrete_connection_id():
    assert LegacySourceConnectionMigration(aws_connection_id=1).aws_connection_id == 1
    with pytest.raises(ValidationError):
        LegacySourceConnectionMigration(aws_connection_id=0)


def test_cost_pricing_keeps_rates_optional_but_non_negative():
    pricing = CostPricingUpdate()
    assert pricing.currency == "USD"
    assert pricing.include_aws_transfer_out is True
    assert pricing.include_oci_costs is True
    assert pricing.aws_deep_archive_bulk_retrieval_usd_per_gib is None
    with pytest.raises(ValidationError):
        CostPricingUpdate(aws_transfer_out_usd_per_gib=-0.01)
    assert CostPricing.__tablename__ == "cost_pricing"


def test_public_price_presentation_matches_aws_price_list_units_without_changing_internal_math():
    # Existing calculation storage uses GiB and Batch/1,000.  The UI now
    # exposes the public AWS units: decimal GB and Batch/1,000,000 objects.
    public_data_rate = 0.023
    internal_data_rate = internal_rate_value("aws_restore_temp_standard_usd_per_gib_month", public_data_rate)
    assert public_rate_value("aws_restore_temp_standard_usd_per_gib_month", internal_data_rate) == pytest.approx(public_data_rate)
    assert public_rate_value("aws_batch_object_usd_per_1000", 0.001) == pytest.approx(1.0)
    assert internal_rate_value("aws_batch_object_usd_per_1000", 1.0) == pytest.approx(0.001)


def test_public_aws_price_list_maps_only_supported_s3_rates():
    def product(sku, group, price):
        return ({"sku": sku, "attributes": {"group": group}}, {sku: {"term": {"priceDimensions": {"rate": {"pricePerUnit": {"USD": str(price)}}}}}})

    products, terms = {}, {}
    for sku, group, price in (
        ("tier1", "S3-API-Tier1", 0.005),
        ("deep", "S3-GlacierDeepArchive-Retrieval-Bulk", 0.0025),
    ):
        item, item_terms = product(sku, group, price)
        products[sku] = item
        terms.update(item_terms)
    rates = public_s3_rates_from_catalog({"products": products, "terms": {"OnDemand": terms}})
    assert rates["aws_s3_put_list_usd_per_1000"] == pytest.approx(5)
    assert rates["aws_deep_archive_bulk_retrieval_usd_per_gib"] == pytest.approx(0.00268435456)
    assert GlobalAwsPricing.__tablename__ == "global_aws_pricing"


def test_public_aws_price_list_preserves_sub_cent_request_rates():
    def product(sku, attributes, price):
        return ({"sku": sku, "attributes": attributes}, {sku: {"term": {"priceDimensions": {"rate": {"pricePerUnit": {"USD": str(price)}}}}}})

    products, terms = {}, {}
    for sku, attributes, price in (
        ("batch-job", {"feeCode": "S3-BatchOperations-Jobs"}, 0.25),
        ("batch-object", {"feeDescription": "Per object fee for object operations performed by Batch Operations"}, 0.000001),
        ("tier1", {"group": "S3-API-Tier1"}, 0.000007),
        ("tier2", {"group": "S3-API-Tier2"}, 0.00000056),
    ):
        item, item_terms = product(sku, attributes, price)
        products[sku] = item
        terms.update(item_terms)
    rates = public_s3_rates_from_catalog({"products": products, "terms": {"OnDemand": terms}})
    assert rates["aws_batch_job_usd"] == pytest.approx(0.25)
    assert rates["aws_batch_object_usd_per_1000"] == pytest.approx(0.001)
    assert rates["aws_s3_put_list_usd_per_1000"] == pytest.approx(0.007)
    assert rates["aws_s3_get_usd_per_1000"] == pytest.approx(0.00056)


def test_public_pricing_uses_standard_storage_and_batch_object_operation_not_similar_skus():
    def product(sku, attributes, price):
        return ({"sku": sku, "attributes": attributes}, {sku: {"term": {"priceDimensions": {"rate": {"pricePerUnit": {"USD": str(price)}}}}}})

    products, terms = {}, {}
    for sku, attributes, price in (
        ("infrequent", {"storageClass": "Infrequent Access", "usagetype": "TimedStorage-SIA-ByteHrs"}, 0.0125),
        ("standard", {"storageClass": "General Purpose", "usagetype": "TimedStorage-ByteHrs"}, 0.023),
        ("manifest", {"feeDescription": "Per object fee to generate Batch Operations Manifest"}, 0.000000015),
        ("object-operation", {"feeDescription": "Per object fee for object operations performed by Batch Operations"}, 0.000001),
    ):
        item, item_terms = product(sku, attributes, price)
        products[sku] = item
        terms.update(item_terms)
    rates = public_s3_rates_from_catalog({"products": products, "terms": {"OnDemand": terms}})
    assert rates["aws_restore_temp_standard_usd_per_gib_month"] == pytest.approx(0.023 * (1024**3 / 1_000_000_000))
    assert rates["aws_batch_object_usd_per_1000"] == pytest.approx(0.001)


def test_public_aws_transfer_catalog_uses_only_external_egress_rate():
    catalog = {"products": {
        "mrap": {"sku": "mrap", "attributes": {"toLocation": "External", "transferType": "InterRegion Outbound"}},
        "global": {"sku": "global", "attributes": {"fromLocation": "Global", "toLocation": "External", "transferType": "AWS Outbound"}},
        "egress": {"sku": "egress", "attributes": {"fromLocation": "South America (Sao Paulo)", "toLocation": "External", "transferType": "AWS Outbound"}},
    }, "terms": {"OnDemand": {
        "mrap": {"term": {"priceDimensions": {"rate": {"pricePerUnit": {"USD": "0.0033"}}}}},
        "global": {"term": {"priceDimensions": {"rate": {"pricePerUnit": {"USD": "0"}}}}},
        "egress": {"term": {"priceDimensions": {"rate": {"pricePerUnit": {"USD": "0.15"}}}}},
    }}}
    rates = public_transfer_rates_from_catalog(catalog)
    assert rates["aws_transfer_out_usd_per_gib"] == pytest.approx(0.1610612736)


def test_cost_pricing_refresh_settings_have_safe_defaults_and_bounds():
    payload = {
        "max_throughput_mbps": 1000, "multipart_part_size_mib": 64,
        "default_wave_size_bytes": 1024, "default_restore_days": 7, "default_restore_tier": "BULK",
        "task_lease_seconds": 300,
    }
    assert RuntimeSettingsUpdate(**payload).cost_pricing_auto_refresh_enabled is True
    assert RuntimeSettingsUpdate(**payload).cost_pricing_refresh_days == 7
    with pytest.raises(ValidationError):
        RuntimeSettingsUpdate(**(payload | {"cost_pricing_refresh_days": 0}))


def test_wave_cost_estimator_documents_transparent_unit_assumptions():
    source = Path("app/main.py").read_text(encoding="utf-8")
    start = source.index("def wave_cost_estimate")
    end = source.index("\n\ndef aws_connection_configuration", 0)
    if end < start:
        end = len(source)
    adapter = source[start:end]
    estimator = Path('app/cost_estimator.py').read_text(encoding='utf-8')
    assert 'cost_estimator.estimate_wave(' in adapter
    for component in ("S3 Batch Operations job", "AWS data transfer out to OCI", "Optional deep SHA-256 audit OCI reads"):
        assert component in estimator
    assert "pricing['expected_restore_poll_cycles']" in estimator
    assert "include_aws_transfer_out =" in estimator
    assert "include_oci_costs =" in estimator
    assert 'total_completeness=' in estimator
    assert "never a promise" in estimator
    assert 'observed_temporary_restore=' in estimator
    assert "observed_temp_gib_months" in estimator


def test_cost_estimate_endpoint_is_explicitly_gated_by_operational_setting():
    source = Path("app/main.py").read_text(encoding="utf-8")
    start = source.index('def get_wave_cost_estimate')
    handler = source[start:source.index('\n\n@app.get("/api/waves/{wave_id}/deep-audit-preview")', start)]
    assert "cost_estimation_enabled" in handler
    assert "Cost estimation is disabled in operational settings" in handler


def test_source_cost_endpoint_uses_created_waves_and_reports_unassigned_inventory():
    source = Path("app/main.py").read_text(encoding="utf-8")
    start = source.index('def get_source_cost_estimate')
    handler = source[start:source.index('\n\n@app.get("/api/waves/{wave_id}/deep-audit-preview")', start)]
    assert "wave_cost_estimate" in handler
    assert "unassigned_objects" in handler
    assert '"currency"' in handler
    assert '"total_completeness"' in handler


def test_public_price_refresh_covers_active_source_regions_including_legacy_sources():
    source = Path("app/main.py").read_text(encoding="utf-8")
    start = source.index("def active_pricing_regions")
    handler = source[start:source.index("\n\ndef refresh_due_global_aws_pricing", start)]
    assert "Source.aws_region" in handler
    assert "AwsConnection.default_region" in handler


def test_expired_restored_copy_requires_explicit_operator_approval_before_reprocess():
    source = Path("app/main.py").read_text(encoding="utf-8")
    handler = source[source.index('def reprocess_wave'):source.index('\n\n@app.post("/api/waves/{wave_id}/retry-restore-evidence")')]
    assert "WaveReprocessRequest" in handler
    assert "restore_reapproval_required" in handler
    assert "explicitly approve the new restore" in handler
    assert "selective_reapproval" in handler
    assert "reapproval_object_ids" in handler
    assert "ObjectState.TRANSFERRED" not in handler
    assert "ObjectState.VERIFIED" not in handler
    assert '"affected_objects"' in handler


def test_dynamic_repack_keeps_non_nullable_object_predictions_valid():
    source = Path("app/main.py").read_text(encoding="utf-8")
    handler = source[source.index("def repackage_unsubmitted_dynamic_waves"):source.index("\n\ndef replan_dynamic_pipeline")]
    assert "planned_transfer_seconds=0" in handler


def test_multi_source_foundation_freezes_destination_route_per_object_revision():
    import app.main as main

    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine)
    with Session() as session:
        project = main.MigrationProject(id=801, name="programa-a")
        source = Source(
            id=802, name="source-route", s3_bucket="source", aws_region="us-east-1",
            destination_bucket="destination", destination_prefix="programa-a/source-route/",
            migration_project=project,
        )
        session.add_all([project, source]); session.flush()
        inserted, updated, changed = main.merge_discovery_rows(session, source, [{
            "source_id": source.id, "object_key": "reports/2026.csv", "size_bytes": 12,
        }])
        assert (inserted, updated, changed) == (1, 0, 0)
        obj = session.scalar(select(ObjectRecord).where(ObjectRecord.source_id == source.id))
        assert obj.destination_object_key == "programa-a/source-route/reports/2026.csv"
        # A later administrative route change cannot rewrite inventory evidence.
        source.destination_prefix = "another-route"
        main.merge_discovery_rows(session, source, [{
            "source_id": source.id, "object_key": "reports/2026.csv", "size_bytes": 12,
        }])
        assert main.object_destination_key(obj) == "programa-a/source-route/reports/2026.csv"
        assert source.migration_project_id == project.id


def test_multi_source_foundation_preserves_legacy_identity_destination_route():
    import app.main as main

    source = Source(name="legacy-route", s3_bucket="source", aws_region="us-east-1",
                    destination_bucket="destination")
    legacy = ObjectRecord(source_id=1, object_key="legacy/key", size_bytes=1)
    assert main.resolve_destination_object_key(source, "legacy/key") == "legacy/key"
    assert main.object_destination_key(legacy) == "legacy/key"
    assert {"migration_project_id", "destination_prefix", "destination_identity_copy"} <= set(Source.__table__.columns.keys())
    assert "destination_object_key" in ObjectRecord.__table__.columns.keys()


def test_project_destination_routes_require_distinct_directory_prefixes():
    import app.main as main

    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine)
    with Session() as session:
        project = main.MigrationProject(name="programa-rotas")
        session.add(project); session.flush()
        alpha = Source(name="source-alpha", s3_bucket="source-alpha", aws_region="us-east-1",
                       destination_bucket="destination", migration_project_id=project.id,
                       destination_prefix="finance")
        beta = Source(name="source-beta", s3_bucket="source-beta", aws_region="us-east-1",
                      destination_bucket="destination", migration_project_id=project.id,
                      destination_prefix="engineering")
        session.add_all([alpha, beta]); session.flush()
        assert main.project_destination_route_conflicts(
            session, project.id, "destination", "finance/reports"
        ) == [{
            "source_id": alpha.id, "source_name": "source-alpha",
            "destination_bucket": "destination", "requested_prefix": "finance/reports",
            "existing_prefix": "finance",
        }]
        assert not main.project_destination_route_conflicts(
            session, project.id, "destination", "financial"
        )
        other_project = main.MigrationProject(name="programa-externo")
        foreign_route = Source(
            name="source-externa", s3_bucket="source-externa", aws_region="us-east-1",
            destination_bucket="destination", migration_project=other_project,
            destination_prefix="shared",
        )
        session.add_all([other_project, foreign_route]); session.flush()
        assert main.project_destination_route_conflicts(
            session, project.id, "destination", "shared/incoming"
        )[0]["source_id"] == foreign_route.id
        with pytest.raises(HTTPException, match="non-empty destination prefix"):
            main.normalized_project_destination_route(session, project.id, "destination", "")
        with pytest.raises(HTTPException, match="requires an explicit migration project"):
            main.normalized_project_destination_route(session, None, "destination", "legacy-prefix")


def test_identity_copy_reserves_the_entire_oci_destination_bucket():
    import app.main as main

    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine)
    with Session() as session:
        project = main.MigrationProject(name="programa-identidade")
        shared = Source(name="source-prefixada", s3_bucket="source-a", aws_region="us-east-1",
                        destination_bucket="destination", migration_project=project,
                        destination_prefix="programa/source-a")
        session.add_all([project, shared]); session.flush()
        with pytest.raises(HTTPException, match="exclusive OCI bucket"):
            main.normalized_project_destination_route(
                session, project.id, "destination", "/", identity_copy=True,
            )
        session.delete(shared); session.flush()
        _, prefix = main.normalized_project_destination_route(
            session, project.id, "destination", "/", identity_copy=True,
        )
        assert prefix == ""
        identity = Source(name="source-identidade", s3_bucket="source-b", aws_region="us-east-1",
                          destination_bucket="destination", migration_project=project,
                          destination_identity_copy=True)
        session.add(identity); session.flush()
        identity.archived_at = datetime.now(timezone.utc)
        with pytest.raises(HTTPException, match="reserved by identity copy"):
            main.normalized_project_destination_route(
                session, project.id, "destination", "programa/source-c",
            )


def test_project_adoption_is_reversible_only_before_inventory_or_waves():
    import app.main as main

    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine)
    with Session() as session:
        project = main.MigrationProject(name="programa-adocao")
        source = Source(name="source-adotavel", s3_bucket="source", aws_region="us-east-1",
                        destination_bucket="destination")
        session.add_all([project, source]); session.flush()
        adopted = main.adopt_source_into_migration_project(
            project.id, source.id,
            main.SourceProjectAdoption(migration_project_id=project.id, destination_prefix="projeto/source"),
            session,
        )
        assert adopted["destination_prefix"] == "projeto/source"
        assert source.migration_project_id == project.id
        assert main.remove_source_from_migration_project(project.id, source.id, session)["migration_project_id"] is None
        session.add(ObjectRecord(source_id=source.id, object_key="frozen", size_bytes=1))
        session.flush()
        with pytest.raises(HTTPException, match="cannot change migration project routing"):
            main.adopt_source_into_migration_project(
                project.id, source.id,
                main.SourceProjectAdoption(migration_project_id=project.id, destination_prefix="another-route"),
                session,
            )


def test_historical_project_association_preserves_route_and_backfills_queue_context():
    import app.main as main

    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine)
    with Session() as session:
        project = main.MigrationProject(name="historico")
        source = Source(
            name="source-historica", s3_bucket="source", aws_region="us-east-1",
            destination_bucket="destination", destination_prefix="legacy/frozen",
        )
        session.add_all([project, source]); session.flush()
        wave = Wave(source_id=source.id, name="wave-001", max_bytes=1,
                    restore_days=3, restore_tier="BULK", status="TRANSFERRING")
        session.add(wave); session.flush()
        obj = ObjectRecord(source_id=source.id, wave_id=wave.id,
                           object_key="payload.bin", size_bytes=1,
                           destination_object_key="legacy/frozen/payload.bin")
        session.add(obj); session.flush()
        queue = TransferQueueItem(source_id=source.id, wave_id=wave.id,
                                  object_id=obj.id, size_bytes=1,
                                  state=main.TransferQueueState.READY)
        session.add(queue); session.flush()

        result = main.associate_historical_source_with_migration_project(
            project.id, source.id,
            main.HistoricalSourceProjectAssociation(migration_project_id=project.id),
            session,
        )

        assert result["route_preserved"] is True
        assert result["queue_items_backfilled"] == 1
        assert source.migration_project_id == project.id
        assert source.destination_prefix == "legacy/frozen"
        assert obj.destination_object_key == "legacy/frozen/payload.bin"
        assert queue.project_id == project.id
        event = session.scalar(select(Event).where(
            Event.kind == "SOURCE_HISTORY_ASSOCIATED_WITH_MIGRATION_PROJECT"
        ))
        assert event is not None and event.migration_project_id == project.id


def test_discovery_only_source_moves_between_projects_without_rewriting_inventory():
    import app.main as main

    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine)
    with Session() as session:
        wrong_project = main.MigrationProject(name="projeto-incorreto")
        target_project = main.MigrationProject(name="projeto-correto")
        source = Source(
            name="source-descoberta", s3_bucket="source", aws_region="us-east-1",
            destination_bucket="destination", destination_prefix="preservado/source",
            migration_project=wrong_project, status="DISCOVERED",
        )
        session.add_all([wrong_project, target_project, source]); session.flush()
        inventory = ObjectRecord(source_id=source.id, object_key="arquivo-grande.bin",
                                 size_bytes=5_000_000, destination_object_key="preservado/source/arquivo-grande.bin")
        session.add(inventory); session.flush()

        moved = main.move_discovered_source_to_migration_project(
            source.id, main.SourceProjectMove(migration_project_id=target_project.id), session,
        )

        assert moved["moved"] is True
        assert source.migration_project_id == target_project.id
        assert source.destination_prefix == "preservado/source"
        assert session.get(ObjectRecord, inventory.id).destination_object_key == "preservado/source/arquivo-grande.bin"
        event = session.scalar(select(Event).where(
            Event.kind == "SOURCE_MOVED_BETWEEN_MIGRATION_PROJECTS"
        ))
        assert event is not None and event.migration_project_id == target_project.id


@pytest.mark.parametrize("status", ["CONFIGURED", "DISCOVERY_FAILED"])
def test_pre_discovery_or_failed_discovery_source_can_move_between_projects(status):
    import app.main as main

    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine)
    with Session() as session:
        wrong_project = main.MigrationProject(name=f"projeto-origem-{status.lower()}")
        target_project = main.MigrationProject(name=f"projeto-destino-{status.lower()}")
        source = Source(
            name=f"source-{status.lower()}", s3_bucket="source", aws_region="us-east-1",
            destination_bucket="destination", destination_prefix="preservado/source",
            migration_project=wrong_project, status=status,
        )
        session.add_all([wrong_project, target_project, source]); session.flush()

        eligible, _reason = main.source_project_move_eligibility(session, source)
        assert eligible is True
        moved = main.move_discovered_source_to_migration_project(
            source.id, main.SourceProjectMove(migration_project_id=target_project.id), session,
        )

        assert moved["moved"] is True
        assert source.migration_project_id == target_project.id


def test_source_project_move_is_blocked_after_a_wave_exists():
    import app.main as main

    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine)
    with Session() as session:
        wrong_project = main.MigrationProject(name="projeto-com-wave")
        target_project = main.MigrationProject(name="projeto-destino")
        source = Source(name="source-com-wave", s3_bucket="source", aws_region="us-east-1",
                        destination_bucket="destination", destination_prefix="preservado/source",
                        migration_project=wrong_project, status="DISCOVERED")
        session.add_all([wrong_project, target_project, source]); session.flush()
        session.add(Wave(source_id=source.id, name="onda-001", max_bytes=1,
                         restore_days=1, restore_tier="BULK", status="READY_FOR_RESTORE"))
        session.flush()

        with pytest.raises(HTTPException, match="Project move is unavailable"):
            main.move_discovered_source_to_migration_project(
                source.id, main.SourceProjectMove(migration_project_id=target_project.id), session,
            )


def test_new_source_requires_an_existing_active_project():
    import app.main as main

    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine)
    payload = main.SourceCreate(
        name="source-sem-projeto", s3_bucket="source", aws_region="us-east-1",
        aws_connection_id=1, destination_bucket="destination",
    )
    with Session() as session, pytest.raises(
        HTTPException, match="Select an active migration project"
    ):
        main.create_source(payload, session)


def test_migration_project_api_persists_project_context_in_events():
    import app.main as main

    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine)
    with Session() as session:
        created = main.create_migration_project(main.MigrationProjectCreate(name="programa-api"), session)
        assert created["name"] == "programa-api"
        event = session.scalar(select(Event).where(Event.migration_project_id == created["id"]))
        assert event is not None
        assert event.kind == "MIGRATION_PROJECT_CREATED"
        archived = main.archive_migration_project(created["id"], session)
        assert archived["status"] == "ARCHIVED"


def test_configured_multi_source_project_is_not_reported_as_completed_with_attention():
    import app.main as main

    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine)
    with Session() as session:
        project = main.MigrationProject(name="programa-preparado")
        session.add(project)
        session.add_all([
            Source(
                name=f"source-preparada-{index}", s3_bucket=f"bucket-{index}",
                aws_region="us-east-1", destination_bucket="destination",
                destination_prefix=f"source-{index}", migration_project=project,
                status="CONFIGURED",
            )
            for index in range(1, 5)
        ])
        session.flush()

        summary = main.migration_project_summary(session, project)

        assert summary["status"] == "CONFIGURED"
        assert summary["source_count"] == 4
        assert all(
            entry["blockers"] == ["inventário ausente"]
            for entry in summary["completion"]["sources"]
        )


def test_completed_empty_discovery_is_not_reported_as_missing_inventory():
    import app.main as main

    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine)
    with Session() as session:
        project = main.MigrationProject(name="programa-vazio")
        source = Source(
            name="bucket-vazio", s3_bucket="empty", aws_region="us-east-1",
            destination_bucket="destination", migration_project=project,
            destination_prefix="empty", status="DISCOVERED",
            discovery_completed_at=datetime.now(timezone.utc),
        )
        session.add_all([project, source]); session.flush()

        summary = main.migration_project_summary(session, project)

        entry = summary["completion"]["sources"][0]
        assert entry["objects"] == 0
        assert entry["delivery_complete"] is True
        assert "inventário ausente" not in entry["blockers"]


def test_legacy_discovered_empty_inventory_is_not_reported_as_missing():
    import app.main as main

    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine)
    with Session() as session:
        project = main.MigrationProject(name="programa-vazio-legado")
        source = Source(
            name="bucket-vazio-legado", s3_bucket="empty-legacy", aws_region="us-east-1",
            destination_bucket="destination", migration_project=project,
            destination_prefix="empty-legacy", status="DISCOVERED",
        )
        session.add_all([project, source]); session.flush()

        summary = main.migration_project_summary(session, project)

        entry = summary["completion"]["sources"][0]
        assert entry["objects"] == 0
        assert entry["delivery_complete"] is True
        assert "inventário ausente" not in entry["blockers"]


def test_successful_empty_discovery_job_is_not_reported_as_missing_after_source_state_regression():
    """A completed zero-object discovery stays valid if a later state reset occurs."""
    import app.main as main

    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine)
    with Session() as session:
        project = main.MigrationProject(name="programa-vazio-com-job")
        source = Source(
            name="bucket-vazio-com-job", s3_bucket="empty-job", aws_region="us-east-1",
            destination_bucket="destination", migration_project=project,
            destination_prefix="empty-job", status="CONFIGURED",
        )
        session.add_all([project, source]); session.flush()
        session.add(DiscoveryJob(source_id=source.id, state=TaskState.SUCCEEDED))
        session.flush()

        summary = main.migration_project_summary(session, project)

        entry = summary["completion"]["sources"][0]
        assert entry["objects"] == 0
        assert entry["delivery_complete"] is True
        assert "inventário ausente" not in entry["blockers"]


def test_migration_project_summary_aggregates_without_erasing_source_evidence():
    import app.main as main

    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine)
    with Session() as session:
        project = main.MigrationProject(name="programa-relatorio")
        source_a = Source(name="source-relatorio-a", s3_bucket="a", aws_region="us-east-1",
                          destination_bucket="destination", migration_project=project,
                          destination_prefix="programa/a", status="DISCOVERED")
        source_b = Source(name="source-relatorio-b", s3_bucket="b", aws_region="us-west-2",
                          destination_bucket="destination", migration_project=project,
                          destination_prefix="programa/b", status="DISCOVERED")
        session.add_all([project, source_a, source_b]); session.flush()
        wave = Wave(source_id=source_a.id, name="wave-relatorio", max_bytes=30,
                    restore_days=1, restore_tier="BULK", status="TRANSFERRING")
        session.add(wave); session.flush()
        session.add_all([
            ObjectRecord(source_id=source_a.id, wave_id=wave.id, object_key="a.bin", size_bytes=10,
                         storage_class="DEEP_ARCHIVE", state=ObjectState.TRANSFERRED),
            ObjectRecord(source_id=source_b.id, object_key="b.bin", size_bytes=20,
                         storage_class="STANDARD", state=ObjectState.VERIFIED),
        ])
        session.flush()
        report = main.migration_project_metrics(session, project)
        assert report["status"] == "RUNNING"
        assert report["inventory"] == {
            "objects": 2, "bytes": 30, "transferred_objects": 2,
            "transferred_bytes": 30, "verified_objects": 1, "failed_objects": 0,
        }
        assert {item["aws_region"] for item in report["sources_detail"]} == {"us-east-1", "us-west-2"}


def test_operational_navigation_reads_only_persisted_inventory_and_wave_headers():
    import app.main as main

    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    with sessionmaker(bind=engine)() as session:
        project = main.MigrationProject(name="bounded-navigation")
        source = Source(name="bounded-source", s3_bucket="source", aws_region="us-east-1",
                        destination_bucket="destination", migration_project=project,
                        status="DISCOVERED", discovery_generation=2,
                        discovery_objects_inserted=1, discovery_inventory_objects=20000000,
                        discovery_size_bytes=250000000000,
                        discovery_storage_classes_json=json.dumps([
                            {'storage_class':'DEEP_ARCHIVE','objects':20000000,'bytes':250000000000}]))
        session.add(source); session.flush()
        wave = Wave(source_id=source.id, name="bounded-wave", max_bytes=100,
                    restore_days=3, restore_tier="BULK", status="TRANSFER_DRAINING")
        wave2 = Wave(source_id=source.id, name="scheduled-wave", max_bytes=100,
                     restore_days=3, restore_tier="BULK", status="RESTORE_SCHEDULED")
        session.add_all([wave,wave2]); session.flush()
        statements = []
        def capture(_connection, _cursor, statement, _parameters, _context, _many):
            statements.append(statement.lower())
        event.listen(engine, "before_cursor_execute", capture)
        try:
            summary = main.migration_project_operational_summary(session, project)
            source_summary = main.source_summary(source.id, session=session, operational=True)
            waves = main.list_project_waves(project.id, operational=True, session=session)
        finally:
            event.remove(engine, "before_cursor_execute", capture)
        assert summary["inventory"]["objects"] == 20000000
        assert summary["inventory"]["bytes"] == 250000000000
        assert summary["inventory"]["transferred_objects"] is None
        assert summary["status"] == "RUNNING"
        assert source_summary["objects"] == 20000000
        assert source_summary['storage_class_sizes'] == [
            {'storage_class':'DEEP_ARCHIVE','objects':20000000,'bytes':250000000000}]
        assert waves["waves"][0]["objects"] is None
        assert summary['waves']=={'total':2,'by_status':{'RESTORE_SCHEDULED':1,'TRANSFER_DRAINING':1}}
        assert any('count(waves.id)' in statement and 'group by waves.status' in statement for statement in statements)
        assert not any("from objects" in statement or "join objects" in statement
                       for statement in statements)


def test_rediscovery_checkpoint_is_not_misreported_as_inventory_total():
    import app.main as main

    source = Source(name="rediscovered", s3_bucket="source", aws_region="us-east-1",
                    destination_bucket="destination", status="DISCOVERED",
                    discovery_generation=2, discovery_objects_inserted=4)
    assert main.source_cached_inventory_count(source) is None
    source.discovery_inventory_objects = 1000
    assert main.source_cached_inventory_count(source) == 1000


def test_operational_queue_keeps_wave_status_without_scanning_objects():
    import app.main as main

    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    with sessionmaker(bind=engine)() as session:
        source = Source(name="queue-operational", s3_bucket="source", aws_region="us-east-1",
                        destination_bucket="destination")
        session.add(source); session.flush()
        session.add(Wave(source_id=source.id, name="wave-operational", max_bytes=100,
                         restore_days=3, restore_tier="BULK", status="TRANSFER_DRAINING"))
        session.flush()
        statements = []
        def capture(_connection, _cursor, statement, _parameters, _context, _many):
            statements.append(statement.lower())
        event.listen(engine, "before_cursor_execute", capture)
        try:
            queue = main.transfer_queue(session=session, operational=True)
        finally:
            event.remove(engine, "before_cursor_execute", capture)
        assert queue["operational_summary"] is True
        assert queue["waves"][0]["status"] == "TRANSFER_DRAINING"
        assert queue["waves"][0]["total_files"] is None
        assert not any("from objects" in statement for statement in statements)
        assert all("state" in statement for statement in statements
                   if "from transfer_queue_items" in statement)


def _align_test_lane_sources(session, *sources):
    import app.main as main
    for index, source in enumerate(sources):
        connection = main.AwsConnection(label=f'lane-account-{index}', secret_ocid=f'lane-secret-{index}',
            aws_account_id='123456789012', default_region='', control_bucket='')
        profile = main.AwsConnectionRegion(aws_connection=connection, aws_region=source.aws_region,
            control_bucket='control', active=True, s3_addressing_style='auto')
        source.aws_connection, source.aws_connection_region = connection, profile
        source.aws_bucket_region = source.aws_region
        main.freeze_source_endpoint_configuration(source, connection)
        session.add(source)


def test_global_lane_selection_uses_one_priority_order_and_persists_evidence():
    import app.main as main

    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine)
    with Session() as session:
        project = main.MigrationProject(name="programa-lane")
        low_source = Source(name="source-lane-low", s3_bucket="low", aws_region="us-east-1",
                            destination_bucket="destination", migration_project=project,
                            destination_prefix="lane/low")
        high_source = Source(name="source-lane-high", s3_bucket="high", aws_region="us-east-1",
                             destination_bucket="destination", migration_project=project,
                             destination_prefix="lane/high")
        _align_test_lane_sources(session, low_source, high_source)
        session.add_all([project, low_source, high_source]); session.flush()
        low_wave = Wave(source_id=low_source.id, name="wave-low", max_bytes=1,
                        restore_days=1, restore_tier="BULK", status="RESTORED")
        high_wave = Wave(source_id=high_source.id, name="wave-high", max_bytes=1,
                         restore_days=1, restore_tier="BULK", status="RESTORED")
        session.add_all([low_wave, high_wave]); session.flush()
        low_object = ObjectRecord(source_id=low_source.id, wave_id=low_wave.id, object_key="low", size_bytes=1, state=ObjectState.RESTORED)
        high_object = ObjectRecord(source_id=high_source.id, wave_id=high_wave.id, object_key="high", size_bytes=1, state=ObjectState.RESTORED)
        session.add_all([low_object, high_object]); session.flush()
        session.add_all([
            TransferQueueItem(project_id=project.id, source_id=low_source.id, wave_id=low_wave.id,
                              object_id=low_object.id, size_bytes=1, state=main.TransferQueueState.READY,
                              priority_score=40, priority_band="NORMAL"),
            TransferQueueItem(project_id=project.id, source_id=high_source.id, wave_id=high_wave.id,
                              object_id=high_object.id, size_bytes=1, state=main.TransferQueueState.READY,
                              priority_score=100, priority_band="CRITICAL"),
        ])
        session.flush()
        selected = main.select_global_transfer_lane_candidate(session, {low_source.id, high_source.id})
        assert selected is not None and selected.source_id == high_source.id
        decision = session.scalar(select(main.TransferLaneDecision).where(
            main.TransferLaneDecision.queue_item_id == selected.id
        ))
        assert decision is not None and decision.project_id == project.id


def test_raiju_claims_only_the_global_lane_winner_across_sources():
    import app.main as main

    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine)
    with Session() as session:
        first = Source(name="source-global-first", s3_bucket="first", aws_region="us-east-1", destination_bucket="destination")
        urgent = Source(name="source-global-urgent", s3_bucket="urgent", aws_region="us-east-1", destination_bucket="destination")
        _align_test_source(first)
        _align_test_source(urgent)
        session.add_all([first, urgent]); session.flush()
        first_wave = Wave(source_id=first.id, name="first-wave", max_bytes=1, restore_days=1, restore_tier="BULK", status="RESTORED")
        urgent_wave = Wave(source_id=urgent.id, name="urgent-wave", max_bytes=1, restore_days=1, restore_tier="BULK", status="RESTORED")
        session.add_all([first_wave, urgent_wave]); session.flush()
        first_object = ObjectRecord(source_id=first.id, wave_id=first_wave.id, object_key="first", size_bytes=1, state=ObjectState.RESTORED)
        urgent_object = ObjectRecord(source_id=urgent.id, wave_id=urgent_wave.id, object_key="urgent", size_bytes=1, state=ObjectState.RESTORED)
        session.add_all([first_object, urgent_object]); session.flush()
        session.add_all([
            TransferQueueItem(source_id=first.id, wave_id=first_wave.id, object_id=first_object.id, size_bytes=1,
                              state=TransferQueueState.READY, priority_score=40, priority_band="NORMAL"),
            TransferQueueItem(source_id=urgent.id, wave_id=urgent_wave.id, object_id=urgent_object.id, size_bytes=1,
                              state=TransferQueueState.READY, priority_score=100, priority_band="CRITICAL"),
            Task(wave_id=first_wave.id, kind="TRANSFER_CONTINUOUS"),
            Task(wave_id=urgent_wave.id, kind="TRANSFER_CONTINUOUS"),
        ])
        session.commit()
        claimed = real_worker.claim_task(session, 120, real_worker.RAIJU_TASK_KINDS)
        assert claimed is not None and claimed.wave_id == urgent_wave.id
        assert session.scalar(select(main.TransferLaneDecision).where(
            main.TransferLaneDecision.source_id == urgent.id
        )) is not None


def test_raiju_reclaim_clears_only_a_recovered_graceful_shutdown_message():
    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine)
    with Session() as session:
        source = Source(name="resume-source", s3_bucket="source", aws_region="us-east-1",
                        destination_bucket="destination")
        session.add(source); session.flush()
        wave = Wave(source_id=source.id, name="resume-wave", max_bytes=1,
                    restore_days=1, restore_tier="BULK", status="TRANSFER_DRAINING")
        session.add(wave); session.flush()
        graceful = Task(
            wave_id=wave.id, kind="TRANSFER_CONTINUOUS", state=TaskState.RUNNING,
            worker_id=real_worker.WORKER_ID,
            lease_expires_at=datetime.now(timezone.utc) + timedelta(minutes=1),
            error="Raiju graceful shutdown; durable checkpoints preserved",
        )
        session.add(graceful)
        session.add(Event(
            wave_id=wave.id,
            kind="TRANSFER_WORKER_GRACEFUL_STOPPED",
            message="Raiju graceful shutdown; durable checkpoints preserved",
        ))
        session.commit()

        claimed = real_worker.claim_task(session, 120, real_worker.RAIJU_TASK_KINDS)

        assert claimed is not None
        assert claimed.state == TaskState.RUNNING
        assert claimed.error is None
        assert session.scalar(select(Event.id).where(
            Event.wave_id == wave.id, Event.kind == "TASK_CLAIMED"
        )) is not None
        historical = session.scalar(select(Event).where(
            Event.wave_id == wave.id,
            Event.kind == "TRANSFER_WORKER_GRACEFUL_STOPPED",
        ))
        assert historical is not None
        assert historical.message == "Raiju graceful shutdown; durable checkpoints preserved"

    with Session() as session:
        source = session.scalar(select(Source))
        wave = session.scalar(select(Wave))
        real_error = Task(
            wave_id=wave.id, kind="TRANSFER_CONTINUOUS", state=TaskState.RUNNING,
            worker_id=real_worker.WORKER_ID,
            lease_expires_at=datetime.now(timezone.utc) + timedelta(minutes=1),
            error="TimeoutError: upstream did not respond",
        )
        # Retire the first claim so this independent recovery candidate wins.
        first = session.scalar(select(Task).where(Task.state == TaskState.RUNNING))
        first.state = TaskState.SUCCEEDED
        session.add(real_error); session.commit()
        claimed = real_worker.claim_task(session, 120, real_worker.RAIJU_TASK_KINDS)
        assert claimed.id == real_error.id
        assert claimed.error == "TimeoutError: upstream did not respond"


def test_project_completion_requires_delivery_integrity_and_surfaces_pending_audit():
    import app.main as main

    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine)
    with Session() as session:
        project = main.MigrationProject(name="programa-integridade")
        source = Source(name="source-integridade", s3_bucket="source", aws_region="us-east-1",
                        destination_bucket="destination", migration_project=project,
                        destination_prefix="integridade/source", status="DISCOVERED")
        session.add_all([project, source]); session.flush()
        wave = Wave(source_id=source.id, name="wave-integridade", max_bytes=1,
                    restore_days=1, restore_tier="BULK", status="COMPLETED")
        session.add(wave); session.flush()
        obj = ObjectRecord(source_id=source.id, wave_id=wave.id, object_key="done.bin",
                           size_bytes=1, state=ObjectState.TRANSFERRED)
        session.add(obj); session.flush()

        awaiting = main.migration_project_summary(session, project)
        assert awaiting["status"] == "COMPLETED_WITH_ATTENTION"
        assert awaiting["completion"]["sources"][0]["blockers"] == ["integridade de entrega pendente"]

        obj.delivery_integrity_status = "OCI_ACCEPTED"
        session.flush()
        completed = main.migration_project_summary(session, project)
        assert completed["status"] == "COMPLETED"

        session.add(Task(wave_id=wave.id, kind="VERIFY_INTEGRITY", state=TaskState.READY))
        session.flush()
        auditing = main.migration_project_summary(session, project)
        assert auditing["status"] == "COMPLETED_WITH_ATTENTION"
        assert "auditoria profunda pendente" in auditing["completion"]["sources"][0]["blockers"]


def test_deleting_pristine_project_source_preserves_project_and_other_sources():
    import app.main as main

    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine)
    with Session() as session:
        project = main.MigrationProject(name="programa-retencao")
        removable = Source(name="source-removivel", s3_bucket="remove", aws_region="us-east-1",
                           destination_bucket="destination", migration_project=project,
                           destination_prefix="retencao/remove")
        retained = Source(name="source-retida", s3_bucket="retain", aws_region="us-west-2",
                          destination_bucket="destination", migration_project=project,
                          destination_prefix="retencao/retain")
        session.add_all([project, removable, retained]); session.commit()

        removed = main.delete_source(removable.id, session)
        assert removed["deleted"] is True
        assert session.get(main.MigrationProject, project.id) is not None
        summary = main.migration_project_summary(session, project)
        assert summary["source_count"] == 1
        assert summary["sources"][0]["id"] == retained.id


def test_project_queue_filter_is_read_only_and_does_not_include_other_sources():
    import app.main as main

    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine)
    with Session() as session:
        project = main.MigrationProject(name="programa-filtro-fila")
        owned = Source(name="source-filtro-owned", s3_bucket="owned", aws_region="us-east-1",
                       destination_bucket="destination", migration_project=project,
                       destination_prefix="filtro/owned")
        external = Source(name="source-filtro-external", s3_bucket="external", aws_region="us-east-1",
                          destination_bucket="destination")
        session.add_all([project, owned, external]); session.flush()
        waves = {}
        for source, name in ((owned, "owned-wave"), (external, "external-wave")):
            wave = Wave(source_id=source.id, name=name, max_bytes=1, restore_days=1,
                        restore_tier="BULK", status="RESTORED")
            session.add(wave); session.flush()
            waves[source.id] = wave
            obj = ObjectRecord(source_id=source.id, wave_id=wave.id, object_key=name,
                               size_bytes=1, state=ObjectState.RESTORED)
            session.add(obj); session.flush()
            session.add(TransferQueueItem(project_id=project.id if source is owned else None,
                                          source_id=source.id, wave_id=wave.id, object_id=obj.id,
                                          size_bytes=1, state=TransferQueueState.READY))
            session.add_all([
                Task(wave_id=wave.id, kind="VERIFY_WAVE", state=TaskState.READY),
                DiscoveryJob(source_id=source.id, state=TaskState.READY),
                Event(source_id=source.id, wave_id=wave.id, kind="TEST_EVENT",
                      message=f"event-{source.name}"),
            ])
        session.commit()

        filtered = main.transfer_queue(session=session, project_id=project.id)
        assert filtered["project_id"] == project.id
        assert {wave["source_id"] for wave in filtered["waves"]} == {owned.id}
        assert main.transfer_queue(session=session)["project_id"] is None
        assert {item["source_name"] for item in main.deep_audits(
            session=session, project_id=project.id
        )["audits"]} == {owned.name}
        assert {item["source_name"] for item in main.discovery_queue(
            session=session, project_id=project.id
        )} == {owned.name}
        assert {item["wave_id"] for item in main.list_tasks(
            session=session, project_id=project.id
        )} == {waves[owned.id].id}
        assert {item["source_name"] for item in main.list_events(
            session=session, project_id=project.id
        )} == {owned.name}
        operations = main.operations_overview(session=session, project_id=project.id)
        assert operations["sources"] == 1
        assert operations["objects"] == 1


def test_event_notification_filters_include_project_only_history_and_paginate():
    import app.main as main

    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    with sessionmaker(bind=engine)() as session:
        project = MigrationProject(name="notification-project")
        other = MigrationProject(name="notification-other")
        session.add_all([project, other])
        session.flush()
        now = datetime.now(timezone.utc)
        session.add_all([
            Event(migration_project_id=project.id, kind="TASK_FAILED_PERMANENTLY",
                  message="failed", created_at=now - timedelta(minutes=3)),
            Event(migration_project_id=project.id, kind="TASK_RECOVERED",
                  message="recovered", created_at=now - timedelta(minutes=2)),
            Event(migration_project_id=project.id, kind="TASK_RETRY_QUEUED",
                  message="retry", created_at=now - timedelta(minutes=1)),
            Event(migration_project_id=other.id, kind="TASK_FAILED_PERMANENTLY",
                  message="other project", created_at=now),
            Event(migration_project_id=project.id, kind="TASK_FAILED_PERMANENTLY",
                  message="old", created_at=now - timedelta(days=8)),
        ])
        session.commit()

        rows = main.list_events(project_id=project.id, since_hours=24 * 7,
                                session=session)
        assert [row["severity"] for row in rows] == ["WARNING", "RESOLUTION", "ERROR"]
        assert {row["message"] for row in rows} == {"failed", "recovered", "retry"}
        errors = main.list_events(project_id=project.id, severity="ERROR", since_hours=24 * 7,
                                  session=session)
        assert [row["message"] for row in errors] == ["failed"]
        assert main.list_events(project_id=project.id, before_id=rows[-1]["id"],
                                before_at=rows[-1]["created_at"],
                                session=session)[0]["message"] == "old"
        with pytest.raises(HTTPException) as invalid:
            main.list_events(severity="CRITICAL", session=session)
        assert invalid.value.status_code == 422


def test_global_lane_uses_durable_project_fairness_only_after_priority_and_expiry():
    import app.main as main

    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine)
    now = datetime.now(timezone.utc).replace(microsecond=0)
    with Session() as session:
        recent_project = main.MigrationProject(name="programa-recentes")
        waiting_project = main.MigrationProject(name="programa-espera")
        recent = Source(name="source-recentes", s3_bucket="recent", aws_region="us-east-1",
                        destination_bucket="destination", migration_project=recent_project,
                        destination_prefix="fair/recent")
        waiting = Source(name="source-espera", s3_bucket="waiting", aws_region="us-west-2",
                         destination_bucket="destination", migration_project=waiting_project,
                         destination_prefix="fair/waiting")
        _align_test_lane_sources(session, recent, waiting)
        session.add_all([recent_project, waiting_project, recent, waiting]); session.flush()
        session.add(main.ProjectSchedulerState(project_id=recent_project.id, selection_count=4,
                                               last_selected_at=now))
        for source, project, name in ((recent, recent_project, "recent"), (waiting, waiting_project, "waiting")):
            wave = Wave(source_id=source.id, name=f"wave-{name}", max_bytes=1, restore_days=1,
                        restore_tier="BULK", status="RESTORED")
            session.add(wave); session.flush()
            obj = ObjectRecord(source_id=source.id, wave_id=wave.id, object_key=name,
                               size_bytes=1, state=ObjectState.RESTORED)
            session.add(obj); session.flush()
            session.add(TransferQueueItem(project_id=project.id, source_id=source.id, wave_id=wave.id,
                                          object_id=obj.id, size_bytes=1, state=TransferQueueState.READY,
                                          priority_score=60, restore_expires_at=now + timedelta(hours=3)))
        session.flush()

        selected = main.select_global_transfer_lane_candidate(session, {recent.id, waiting.id}, now=now)
        assert selected is not None and selected.source_id == waiting.id
        state = session.scalar(select(main.ProjectSchedulerState).where(
            main.ProjectSchedulerState.project_id == waiting_project.id
        ))
        assert state is not None and state.selection_count == 1
        assert state.last_selected_at.replace(tzinfo=timezone.utc) == now


def test_global_lane_considers_each_equal_weight_source_before_fair_tie_break():
    import app.main as main

    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine)
    now = datetime.now(timezone.utc).replace(microsecond=0)
    with Session() as session:
        project = main.MigrationProject(name="programa-fonte-ponderada")
        recently_selected = Source(name="source-recent", s3_bucket="recent", aws_region="us-east-1",
                                   destination_bucket="destination", migration_project=project,
                                   destination_prefix="weighted/recent")
        waiting = Source(name="source-waiting", s3_bucket="waiting", aws_region="us-east-1",
                         destination_bucket="destination", migration_project=project,
                         destination_prefix="weighted/waiting")
        _align_test_lane_sources(session, recently_selected, waiting)
        session.add_all([project, recently_selected, waiting]); session.flush()
        recent_wave = Wave(source_id=recently_selected.id, name="recent", max_bytes=1,
                           restore_days=1, restore_tier="BULK", status="RESTORED")
        waiting_wave = Wave(source_id=waiting.id, name="waiting", max_bytes=1,
                            restore_days=1, restore_tier="BULK", status="RESTORED")
        session.add_all([recent_wave, waiting_wave]); session.flush()
        recent_items = []
        for index in range(12):
            obj = ObjectRecord(source_id=recently_selected.id, wave_id=recent_wave.id,
                               object_key=f"recent-{index}", size_bytes=1, state=ObjectState.RESTORED)
            session.add(obj); session.flush()
            item = TransferQueueItem(project_id=project.id, source_id=recently_selected.id,
                                     wave_id=recent_wave.id, object_id=obj.id, size_bytes=1,
                                     state=TransferQueueState.READY, priority_score=60,
                                     restore_expires_at=now + timedelta(hours=3))
            session.add(item)
            recent_items.append(item)
        waiting_object = ObjectRecord(source_id=waiting.id, wave_id=waiting_wave.id,
                                      object_key="waiting", size_bytes=1, state=ObjectState.RESTORED)
        session.add(waiting_object); session.flush()
        waiting_item = TransferQueueItem(project_id=project.id, source_id=waiting.id,
                                         wave_id=waiting_wave.id, object_id=waiting_object.id, size_bytes=1,
                                         state=TransferQueueState.READY, priority_score=60,
                                         restore_expires_at=now + timedelta(hours=3))
        session.add(waiting_item); session.flush()
        session.add(main.TransferLaneDecision(project_id=project.id, source_id=recently_selected.id,
                                               queue_item_id=recent_items[0].id, priority_score=60,
                                               reason="previous source cohort", candidates_json="[]",
                                               created_at=now))
        session.flush()

        selected = main.select_global_transfer_lane_candidate(
            session, {recently_selected.id, waiting.id}, now=now
        )
        assert selected is not None
        assert selected.source_id == waiting.id


def test_project_wave_groups_remain_logical_and_link_each_real_wave():
    import app.main as main

    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine)
    with Session() as session:
        project = main.MigrationProject(name="programa-grupos")
        source = Source(name="source-grupos", s3_bucket="grouped", aws_region="us-east-1",
                        destination_bucket="destination", migration_project=project,
                        destination_prefix="groups/source")
        session.add_all([project, source]); session.flush()
        wave = Wave(source_id=source.id, name="wave-small", max_bytes=10,
                    restore_days=1, restore_tier="BULK", status="RESTORE_SCHEDULED")
        session.add(wave); session.flush()
        session.add(ObjectRecord(source_id=source.id, wave_id=wave.id, object_key="small.bin",
                                 size_bytes=10, state=ObjectState.WAVE_ASSIGNED))
        session.flush()

        groups = main.migration_project_wave_groups(project.id, max_wave_bytes=100, session=session)
        row = groups["groups"][0]["waves"][0]
        assert groups["groups"][0]["objects"] == 1
        assert row["wave_id"] == wave.id
        assert row["actions"]["report"] == f"/api/waves/{wave.id}/report"
        assert "one_time" in row["cost"]


def test_multi_source_project_reuses_connection_across_regions_and_isolates_same_key():
    import app.main as main

    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine)
    with Session() as session:
        connection = AwsConnection(
            label="shared-account", secret_ocid="ocid1.vaultsecret.test.shared",
            aws_account_id="123456789012", default_region="us-east-1",
            control_bucket="control-bucket",
        )
        project = main.MigrationProject(name="programa-multirregiao")
        east_a = Source(
            name="source-east-a", s3_bucket="east-a", aws_region="us-east-1",
            aws_connection=connection, destination_bucket="destination",
            destination_prefix="program/east-a", migration_project=project,
        )
        east_b = Source(
            name="source-east-b", s3_bucket="east-b", aws_region="us-east-1",
            aws_connection=connection, destination_bucket="destination",
            destination_prefix="program/east-b", migration_project=project,
        )
        west = Source(
            name="source-west", s3_bucket="west", aws_region="us-west-2",
            aws_connection=connection, destination_bucket="destination",
            destination_prefix="program/west", migration_project=project,
        )
        session.add_all([connection, project, east_a, east_b, west]); session.flush()
        for source in (east_a, east_b, west):
            main.merge_discovery_rows(session, source, [{
                "source_id": source.id, "object_key": "shared/report.csv", "size_bytes": 10,
            }])
        objects = list(session.scalars(select(ObjectRecord).order_by(ObjectRecord.source_id)))
        assert east_a.aws_connection_id == east_b.aws_connection_id == west.aws_connection_id
        assert {east_a.aws_region, east_b.aws_region, west.aws_region} == {"us-east-1", "us-west-2"}
        assert len({obj.destination_object_key for obj in objects}) == 3
        assert {obj.object_key for obj in objects} == {"shared/report.csv"}
        with pytest.raises(HTTPException, match="overlaps"):
            main.normalized_project_destination_route(
                session, project.id, "destination", "program/east-a/reports"
            )


def test_postgres_claims_lock_only_non_nullable_task_and_discovery_tables(monkeypatch):
    """PostgreSQL rejects an unqualified FOR UPDATE on an OUTER JOIN."""
    from sqlalchemy.dialects import postgresql

    statements = []
    # This test captures only the generated task SQL. The real row-lock
    # barrier is covered separately by PostgreSQL concurrency integration.
    monkeypatch.setattr(real_worker.maintenance, "locked_control", lambda _connection, **_kwargs: {"active": False})
    # This focused SQL compiler double has no database. Persistent auth scopes
    # and claim isolation have their own native PostgreSQL integration tests.
    monkeypatch.setattr(real_worker.aws_auth_blocker, 'blocked_source_ids', lambda _session: set())

    class CaptureSession:
        def connection(self):
            return None

        def execute(self, statement):
            # No active Express grant in this SQL compilation fixture.
            self.scalars(statement)
            return self

        def mappings(self):
            return self

        def first(self):
            return None

        def scalars(self, statement):
            statements.append(str(statement.compile(
                dialect=postgresql.dialect(), compile_kwargs={"literal_binds": True}
            )))
            return []

        def scalar(self, statement):
            statements.append(str(statement.compile(
                dialect=postgresql.dialect(), compile_kwargs={"literal_binds": True}
            )))
            return None

    session = CaptureSession()
    assert real_worker.claim_task(session, 120) is None
    assert real_worker.claim_discovery_job(session, 120) is None
    assert any("FOR UPDATE OF tasks SKIP LOCKED" in sql for sql in statements)
    assert any("FOR UPDATE OF discovery_jobs SKIP LOCKED" in sql for sql in statements)


def test_cold_restore_slot_budget_stays_at_two_across_projects_and_sources():
    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine)
    initial = datetime(2026, 9, 20, 12, 0, tzinfo=timezone.utc)
    with Session() as session:
        import app.main as main

        settings = RuntimeSettings(
            # Four is only the evidence-backed ceiling. A cold multi-source
            # launch must not let every source consume a two-slot baseline.
            id=1, dynamic_restore_max_slots=4,
            continuous_transfer_min_buffer_seconds=3 * 3600,
            continuous_transfer_target_buffer_seconds=6 * 3600,
            continuous_transfer_max_buffer_seconds=24 * 3600,
        )
        session.add(settings)
        waves = []
        for index, region in enumerate(("us-east-1", "us-west-2", "eu-west-1"), start=1):
            project = main.MigrationProject(name=f"project-{index}")
            source = Source(
                name=f"source-{index}", s3_bucket=f"source-{index}", aws_region=region,
                destination_bucket="destination", destination_prefix=f"project-{index}/source",
                migration_project=project,
            )
            run = DynamicPipelineRun(
                source=source, status="SCHEDULED", scheduled_restores=True,
                restore_horizon_waves=3, restore_days=7, restore_tier="BULK",
            )
            session.add_all([project, source, run]); session.flush()
            wave = Wave(
                source=source, pipeline_run_id=run.id, name=f"wave-{index}", max_bytes=1,
                restore_days=7, restore_tier="BULK", status="RESTORE_SCHEDULED",
                planner_mode="DYNAMIC", planned_restore_at=initial,
                planned_transfer_start_at=initial + timedelta(hours=48),
                predicted_restore_first_seconds=48 * 3600,
                predicted_transfer_seconds=3600,
            )
            session.add(wave); session.flush()
            session.add(ObjectRecord(
                source_id=source.id, wave_id=wave.id, object_key=f"archive-{index}.bin",
                size_bytes=1, state=ObjectState.WAVE_ASSIGNED,
            ))
            waves.append(wave)
        session.flush()

        assert release_dynamic_restore_horizon(session, settings, now=initial) == 2
        released = set(session.scalars(select(Task.wave_id).where(
            Task.kind == "SUBMIT_BATCH_RESTORE"
        )))
        assert len(released) == 2
        assert len(released.intersection({wave.id for wave in waves})) == 2
        assert session.scalar(select(Event.id).where(
            Event.kind == "DYNAMIC_RESTORE_DEFERRED"
        )) is not None


def test_competing_source_cannot_idle_an_unfilled_raiju_cohort(monkeypatch):
    """Fairness yields after the cohort is full, not after its first object."""
    monkeypatch.setattr(
        real_worker, "global_lane_has_competing_ready_item",
        lambda _session, _source_id: True,
    )

    assert not real_worker.global_lane_should_yield_after_fill(None, 1, 1, 5)
    assert not real_worker.global_lane_should_yield_after_fill(None, 1, 4, 5)
    assert real_worker.global_lane_should_yield_after_fill(None, 1, 5, 5)
    # A completed slot must not be replenished forever by the current source.
    assert real_worker.global_lane_should_yield_after_fill(None, 1, 5, 5, active_workers=1)


def test_project_pause_resume_survives_control_database_reopen(tmp_path):
    import app.main as main

    database = tmp_path / "multi-source-restart.db"
    engine = create_engine(f"sqlite+pysqlite:///{database}")
    Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine)
    with Session() as session:
        project = main.MigrationProject(name="programa-recuperavel")
        source = Source(
            name="source-recuperavel", s3_bucket="source", aws_region="us-east-1",
            destination_bucket="destination", destination_prefix="recovery/source",
            migration_project=project,
        )
        wave = Wave(
            source=source, name="wave-recuperavel", max_bytes=1, restore_days=7,
            restore_tier="BULK", status="RESTORING",
        )
        session.add_all([project, source, wave]); session.flush()
        session.add(Task(wave_id=wave.id, kind="POLL_RESTORE", state=TaskState.READY))
        session.commit()
        project_id, wave_id = project.id, wave.id
        paused = main.pause_migration_project(project_id, session)
        assert paused["status"] == "PAUSED"

    engine.dispose()
    reopened = create_engine(f"sqlite+pysqlite:///{database}")
    ReopenedSession = sessionmaker(bind=reopened)
    with ReopenedSession() as session:
        assert session.get(main.MigrationProject, project_id).status == "PAUSED"
        resumed = main.resume_migration_project(project_id, session)
        # The restore task was never cancelled, so the project returns to its
        # durable running step after the admission fence is lifted.
        assert resumed["status"] == "RUNNING"
        assert session.get(main.MigrationProject, project_id).status == "CONFIGURED"
        # Project pause is an admission fence; it does not rewrite a wave or
        # compete with a live Raiju lease. The original durable step remains.
        assert session.get(Wave, wave_id).status == "RESTORING"
        assert session.scalar(select(Event.id).where(
            Event.migration_project_id == project_id,
            Event.kind == "MIGRATION_PROJECT_RESUMED",
        )) is not None
