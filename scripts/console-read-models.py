#!/usr/bin/env python3
"""Explicit local projection administration; no cloud calls or implicit rollout."""

import argparse
import json
import re
import sys

from app import console_read_models as models
from app import console_generation_rebuild as rebuild, console_generation_cleanup as cleanup
from app import console_generation_cutover as cutover
from app import console_archive_normalize as archive_normalize
from app import console_archive_reference as archive_reference
from app import console_failure_artifacts as failure_artifacts
from app import console_completion_texts as completion_texts
from app import console_wave_report_reference as wave_report_reference
from app import console_current_report_inputs as wave_report_inputs
from app.main import engine


def operational_validation_passed(result, panel, scope):
    """Do not report a successful check for a mismatch or an incomplete receipt."""
    if not (isinstance(result, dict) and result.get('family') == panel
            and type(result.get('scope_id')) is int and result['scope_id'] == scope
            and result.get('matches') is True and result.get('promoted') is False
            and type(result.get('version')) is int and result['version'] > 0):
        return False
    checked = result.get('monitor_waves_checked')
    return panel != 'transfer-queue' or (type(checked) is int and checked >= 0)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("status", "start-bootstrap", "expand-bootstrap", "tick", "suspend", "resume",
                                           "promote-executive", "demote-executive",
                                           "rebuild-source", "cancel-source-rebuild",
                                           "start-rebuild", "cancel-rebuild", "promote-rebuild",
                                           "validate-panel", "promote-panel", "demote-panel", "cancel-panel-validation",
                                           "enable-cost-documents", "disable-cost-documents",
                                           'enable-report-vectors', 'disable-report-vectors', 'rebuild-report-vectors',
                                           'enable-wave-reports', 'disable-wave-reports', 'rebuild-wave-reports',
                                           'prepare-completion-geometry', 'prepare-completion-membership', 'prepare-completion-queue-links',
                                           'prepare-completion-events', 'prepare-flight-live-inputs', 'build-source-completion','cancel-source-completion','source-completion-status',
                                           'retry-source-completion-retention',
                                           'watch-source-completion','unwatch-source-completion',
                                           'watch-source-throughput','unwatch-source-throughput','source-throughput-status',
                                           'compare-source-throughput','cancel-source-throughput-comparison','source-throughput-comparison-status',
                                           'prepare-source-raw-tracking','source-raw-tracking-status',
                                           'prepare-source-raw-closure','source-raw-closure-status','cancel-source-raw-closure',
                                           'capture-source-completion-reference','cancel-source-completion-reference','source-completion-reference-status',
                                           'enable-batch-results', 'disable-batch-results',
                                           'inspect-recovery-archive', 'normalize-recovery-archive', 'rebuild-recovery-archive',
                                           'compare-current-wave-report',
                                           'promote-report-source', 'demote-report-source',
                                           'compare-recovery-report', 'normalize-failure-evidence', 'rebuild-failure-evidence',
                                           'normalize-completion-text'))
    parser.add_argument("--panel", choices=sorted(models.panels.READERS))
    parser.add_argument("--scope-id", type=int)
    parser.add_argument("--project-id", type=int)
    parser.add_argument("--source-id", type=int)
    parser.add_argument('--wave-id', type=int)
    parser.add_argument('--item-id', type=int)
    parser.add_argument('--batch-id', type=int)
    parser.add_argument('--max-text-bytes', type=int)
    parser.add_argument('--point-generation')
    parser.add_argument('--max-closure-members',type=int)
    parser.add_argument('--max-failure-bytes', type=int)
    parser.add_argument('--failure-budget-seconds', type=float)
    parser.add_argument('--max-archive-bytes', type=int)
    parser.add_argument('--archive-budget-seconds', type=float)
    parser.add_argument('--max-report-bytes', type=int)
    parser.add_argument('--report-budget-seconds', type=float)
    parser.add_argument("--execution-id")
    parser.add_argument("--grace-seconds", type=int)
    parser.add_argument("--batch-size", type=int, default=200)
    parser.add_argument("--budget-seconds", type=float, default=2.0)
    parser.add_argument("--confirm", action="store_true")
    parser.add_argument("--wait-seconds", type=int,
        help="Operations and transfer-queue: wait 0–120 s (operations validation defaults to 30 s; otherwise 0 s)")
    parser.add_argument("--all", action="store_true", dest="all_sources")
    options = parser.parse_args()
    wait_supported = (options.action in {'validate-panel', 'promote-panel'}
                      and options.panel in models.panels.COMPARISON_WAIT_FAMILIES)
    if options.wait_seconds is not None and (not wait_supported or not 0 <= options.wait_seconds <= 120):
        parser.error("--wait-seconds requires validate-panel or promote-panel for operations or transfer-queue and 0..120 seconds")
    archive_writers={'normalize-recovery-archive','rebuild-recovery-archive'}
    archive_work={*archive_writers,'compare-recovery-report'}
    archive_actions={'inspect-recovery-archive',*archive_work}
    failure_actions={'normalize-failure-evidence','rebuild-failure-evidence'}
    text_work = options.action == 'normalize-completion-text'
    source_reference = options.action in {'capture-source-completion-reference','cancel-source-completion-reference','source-completion-reference-status'}
    source_series_reference=options.action in {'compare-source-throughput','cancel-source-throughput-comparison','source-throughput-comparison-status'}
    source_closure=options.action in {'prepare-source-raw-closure','source-raw-closure-status','cancel-source-raw-closure'}
    source_build = source_reference or source_series_reference or source_closure or options.action in {'build-source-completion','cancel-source-completion','source-completion-status','retry-source-completion-retention',
        'watch-source-completion','unwatch-source-completion',
        'watch-source-throughput','unwatch-source-throughput','source-throughput-status'}
    if options.max_closure_members is not None:
        from app import console_source_raw_closure as closure
        if options.action!='prepare-source-raw-closure' or not 2<=options.max_closure_members<=closure.MAX_MEMBERS:
            parser.error('--max-closure-members requires prepare-source-raw-closure and must be 2..100000000')
    if options.action=='retry-source-completion-retention':
        if not re.fullmatch(r'[0-9a-f]{32}',options.point_generation or ''):
            parser.error('Retention retry requires an exact --point-generation')
    elif options.point_generation is not None:
        parser.error('--point-generation is only accepted for an explicit retention retry')
    if source_build and (options.source_id is None or not 0 < options.source_id < 2**63
            or any(value is not None for value in (options.project_id,options.scope_id,options.panel,options.execution_id,
                options.grace_seconds,options.wave_id,options.item_id,options.batch_id)) or options.all_sources):
        parser.error('Source-specific work requires only an exact positive --source-id')
    if text_work:
        if options.batch_id is None or not 0 < options.batch_id < 2**63:
            parser.error('An exact positive --batch-id is required')
        if any(value is not None for value in (options.item_id, options.wave_id, options.project_id,
                options.source_id, options.scope_id, options.panel, options.execution_id, options.grace_seconds)) or options.all_sources:
            parser.error('Completion text normalization accepts one exact batch, not a wider scope')
    elif options.batch_id is not None:
        parser.error('--batch-id is only accepted for explicit completion text normalization')
    if options.max_text_bytes is not None and (not (text_work or options.action in {'build-source-completion','watch-source-completion'})
            or not 1 <= options.max_text_bytes <= completion_texts.MAX_BYTES):
        parser.error('--max-text-bytes requires explicit text normalization/source completion work within the physical limit')
    report_work={'compare-current-wave-report'}
    panel_actions = {'validate-panel', 'promote-panel', 'demote-panel'}
    report_panel = options.action in panel_actions and options.panel == 'wave-report'
    report_comparison = options.action in {'validate-panel', 'promote-panel'} and report_panel and (
        options.scope_id is not None and options.scope_id > 0)
    source_report_comparison = (options.action in {'validate-panel','promote-panel'} and options.panel=='source-report'
        and options.scope_id is not None and 0<options.scope_id<2**63)
    report_source_actions = {'promote-report-source', 'demote-report-source'}
    if options.action in report_source_actions and (
            options.source_id is None or not 0 < options.source_id < 2**63
            or any(value is not None for value in (options.project_id, options.scope_id, options.panel,
                options.execution_id, options.grace_seconds)) or options.all_sources):
        parser.error('Report source policy requires only an exact positive --source-id')
    if options.action in failure_actions:
        if options.item_id is None or not 0<options.item_id<2**63:
            parser.error('An exact positive --item-id is required')
        if any(value is not None for value in (options.wave_id,options.project_id,options.source_id,options.scope_id,
                options.panel,options.execution_id,options.grace_seconds))or options.all_sources:
            parser.error('Failure normalization accepts one item, not a wider scope')
    elif options.item_id is not None:
        parser.error('--item-id is only accepted for explicit failure evidence work')
    if options.max_failure_bytes is not None and (options.action not in failure_actions
            or not 1<=options.max_failure_bytes<=failure_artifacts.MAX_BYTES):
        parser.error('--max-failure-bytes is only accepted for failure work within the physical Text limit')
    if options.failure_budget_seconds is not None and (options.action not in failure_actions
            or not .01<=options.failure_budget_seconds<=archive_normalize.MAX_SECONDS):
        parser.error('--failure-budget-seconds is only accepted for explicit failure work and must be .01..900')
    if options.action in archive_actions|report_work:
        if options.wave_id is None or not 0<options.wave_id<2**63:
            parser.error('An exact positive --wave-id is required')
        if any(value is not None for value in (options.project_id,options.source_id,options.scope_id,
                options.panel,options.execution_id,options.grace_seconds))or options.all_sources:
            parser.error('Report/archive administration uses only an explicit --wave-id, never a scope expansion')
    elif options.wave_id is not None:
        parser.error('--wave-id is only accepted for explicit report/archive administration')
    if options.max_report_bytes is not None and (options.action not in report_work and not report_comparison and not source_report_comparison
            and options.action != 'capture-source-completion-reference'
            or not (8*1024**2 if source_report_comparison else 1)<=options.max_report_bytes<=(2**31 if source_report_comparison else wave_report_inputs.MAX_BYTES)):
        parser.error('--max-report-bytes requires explicit report work within its byte admission (source-report: 8MiB..2GiB)')
    if options.report_budget_seconds is not None and (options.action not in report_work and not report_comparison and not source_report_comparison
            or not .01<=options.report_budget_seconds<=(120 if source_report_comparison else wave_report_inputs.MAX_SECONDS)):
        parser.error('--report-budget-seconds requires explicit report work within its time admission (source-report: .01..120)')
    if options.max_archive_bytes is not None and (options.action not in archive_work
            or not 1<=options.max_archive_bytes<=archive_normalize.MAX_BYTES):
        parser.error('--max-archive-bytes is only accepted for explicit archive work and must fit the physical archive limit')
    if options.archive_budget_seconds is not None and (options.action not in archive_work
            or not .01<=options.archive_budget_seconds<=archive_normalize.MAX_SECONDS):
        parser.error('--archive-budget-seconds is only accepted for explicit archive work and must be .01..900')
    if options.action in {'enable-batch-results', 'disable-batch-results'} and (
            any(value is not None for value in (options.project_id, options.source_id, options.scope_id,
                options.panel, options.execution_id, options.grace_seconds)) or options.all_sources):
        parser.error('Batch producer follows the existing frozen capture cohort; scope options are not accepted')
    if options.action in {'enable-cost-documents', 'disable-cost-documents'} and (
            any(value is not None for value in (options.project_id, options.source_id, options.scope_id,
                options.panel, options.execution_id, options.grace_seconds)) or options.all_sources):
        parser.error('Cost producer follows the existing capture cohort; scope options are not accepted')
    if options.action in {'enable-report-vectors', 'disable-report-vectors', 'rebuild-report-vectors',
            'enable-wave-reports', 'disable-wave-reports', 'rebuild-wave-reports', 'prepare-completion-geometry',
            'prepare-completion-membership', 'prepare-completion-queue-links', 'prepare-completion-events','prepare-flight-live-inputs'} and (
            any(value is not None for value in (options.project_id, options.source_id, options.scope_id,
                options.panel, options.execution_id, options.grace_seconds)) or options.all_sources):
        parser.error('Report producer follows the existing capture cohort; scope options are not accepted')
    raw_preparation=options.action in {'prepare-source-raw-tracking','source-raw-tracking-status'}
    if raw_preparation and any(value is not None for value in (options.project_id,options.source_id,options.scope_id,
            options.panel,options.execution_id,options.grace_seconds,options.wave_id,options.item_id,options.batch_id)):
        parser.error('Raw tracking preparation is installation-wide; object/project/source selectors are not accepted')
    if options.action=='prepare-source-raw-tracking' and not options.all_sources:
        parser.error('Raw tracking preparation requires explicit --all and --confirm')
    if options.action not in {'status','inspect-recovery-archive','source-completion-status','source-completion-reference-status',
            'source-raw-tracking-status','source-raw-closure-status','source-throughput-status','source-throughput-comparison-status'} and not options.confirm:
        parser.error("An administrative action requires --confirm (reference validation may scan inventory)")
    generation_actions = {'start-rebuild', 'cancel-rebuild', 'promote-rebuild'}
    if options.action in generation_actions:
        if any(value is not None for value in (options.project_id, options.source_id, options.scope_id, options.panel)) or options.all_sources:
            parser.error('Generation rebuild preserves the existing capture cohort; scope options are not accepted')
        if options.action != 'start-rebuild':
            if not options.execution_id or re.fullmatch('[0-9a-f]{32}', options.execution_id) is None:
                parser.error('An exact lowercase 32-character --execution-id is required')
        elif options.execution_id is not None:
            parser.error('start-rebuild allocates a new execution ID')
    elif options.execution_id is not None:
        parser.error('--execution-id is only accepted for cancel-rebuild or promote-rebuild')
    if options.grace_seconds is not None and (options.action != 'promote-rebuild' or not 60 <= options.grace_seconds <= 86400):
        parser.error('--grace-seconds is only accepted for promote-rebuild and must be 60..86400')
    if options.all_sources and (options.action not in {"start-bootstrap", "expand-bootstrap",'prepare-source-raw-tracking','source-raw-tracking-status'}
                               or options.project_id is not None or options.source_id is not None):
        parser.error("--all cannot be combined with a project/source or another action")
    if options.action == "start-bootstrap":
        if options.project_id is not None and options.source_id is not None:
            parser.error("Choose --project-id OR --source-id, never both")
        if any(value is not None and value <= 0 for value in (options.project_id, options.source_id)):
            parser.error("Bootstrap scope IDs must be positive")
    if options.action == "expand-bootstrap" and (not options.all_sources or options.project_id is not None or options.source_id is not None):
        parser.error("Expansion requires --all and cannot select another project/source")
    if options.action in {"validate-panel", "promote-panel", "demote-panel", 'cancel-panel-validation'}:
        if options.project_id is not None or options.source_id is not None:
            parser.error('Panel administration uses only --panel and --scope-id')
        if options.panel is None or options.scope_id is None or options.scope_id < 0:
            parser.error("--panel and non-negative --scope-id are required")
        if not models.panels.valid_scope(options.panel, options.scope_id):
            parser.error("Invalid scope: catalogs use 0; wave-report accepts a wave ID or global policy 0")
        if options.action == 'cancel-panel-validation' and options.panel not in models.panels.PARENT_FAMILIES:
            parser.error('Only paged parent financial validations have a cancellable checkpoint')
    if options.action in {"promote-executive", "demote-executive"} and (not options.project_id or options.project_id <= 0):
        parser.error("A positive --project-id is required")
    if options.action in {"rebuild-source", "cancel-source-rebuild"} and (not options.source_id or options.source_id <= 0):
        parser.error("A positive --source-id is required")
    if not 1 <= options.batch_size <= 1000 or not .01 <= options.budget_seconds <= 30:
        parser.error("Budget requires batch-size 1..1000 and budget-seconds .01..30")
    try:
        if options.action == "start-bootstrap":
            result = models.start_bootstrap(engine, project_id=options.project_id, source_id=options.source_id)
        elif options.action == "expand-bootstrap":
            result = models.expand_bootstrap(engine)
        elif options.action == "tick":
            result = models.consume(engine, batch_size=options.batch_size, budget_seconds=options.budget_seconds)
        elif options.action == "promote-executive":
            result = models.promote_executive(engine, options.project_id)
        elif options.action == "demote-executive":
            result = models.demote_executive(engine, options.project_id)
        elif options.action in {"suspend", "resume"}:
            result = models.suspend(engine, resume=options.action == "resume")
        elif options.action in {"rebuild-source", "cancel-source-rebuild"}:
            result = models.inventory.configure_rebuild(engine, options.source_id,
                cancel=options.action == "cancel-source-rebuild")
        elif options.action == 'start-rebuild':
            result = rebuild.request(engine)
        elif options.action == 'cancel-rebuild':
            result = cleanup.cancel(engine, options.execution_id)
        elif options.action == 'promote-rebuild':
            result = cutover.promote(engine, options.execution_id,
                grace_seconds=options.grace_seconds if options.grace_seconds is not None else cutover.DEFAULT_GRACE_SECONDS)
        elif options.action in {"validate-panel", "promote-panel", "demote-panel"}:
            report_options = {}
            if wait_supported:
                default_wait = 30 if options.action == 'validate-panel' and options.panel == 'operations' else 0
                report_options['wait_seconds'] = default_wait if options.wait_seconds is None else options.wait_seconds
                report_options['on_wait'] = lambda reason: print(reason, "Nova tentativa automática.", file=sys.stderr, flush=True)
            if report_panel or source_report_comparison:
                if options.max_report_bytes is not None:
                    report_options['max_report_bytes'] = options.max_report_bytes
                if options.report_budget_seconds is not None:
                    report_options['report_budget_seconds'] = options.report_budget_seconds
            result = models.panels.configure_reader(engine, options.panel, options.scope_id,
                promote=options.action == "promote-panel", demote=options.action == "demote-panel", **report_options)
        elif options.action in report_source_actions:
            from app import console_wave_report_gate as report_gate
            result = report_gate.configure_source(engine, options.source_id,
                demote=options.action == 'demote-report-source')
        elif options.action == 'cancel-panel-validation':
            from app import console_cost_parent_reference as reference
            result = reference.configure_reader(engine, options.panel, options.scope_id, cancel=True)
        elif options.action in {'enable-cost-documents', 'disable-cost-documents'}:
            result = models.cost_parents.configure_producer(engine, enabled=options.action == 'enable-cost-documents')
        elif options.action in {'enable-batch-results', 'disable-batch-results'}:
            result = models.batch_activation.configure(engine,
                enabled=options.action == 'enable-batch-results', confirmed=True)
        elif options.action in {'enable-report-vectors', 'disable-report-vectors', 'rebuild-report-vectors'}:
            result = models.report_vectors.configure_producer(engine,
                enabled=options.action != 'disable-report-vectors', rebuild=options.action == 'rebuild-report-vectors')
        elif options.action in {'enable-wave-reports', 'disable-wave-reports', 'rebuild-wave-reports'}:
            result = models.wave_report_frames.configure(engine,
                enable=options.action != 'disable-wave-reports', rebuild=options.action == 'rebuild-wave-reports')
        elif options.action == 'prepare-flight-live-inputs':
            result = models.flight_live_inputs.request_preparation(engine)
        elif options.action == 'prepare-completion-geometry':
            from app import console_completion_geometry
            result = console_completion_geometry.prepare(engine)
        elif options.action == 'prepare-completion-membership':
            from app import console_completion_membership
            result = console_completion_membership.prepare(engine)
        elif options.action == 'prepare-completion-queue-links':
            from app import console_completion_queue_links
            result = console_completion_queue_links.prepare(engine)
        elif options.action == 'prepare-completion-events':
            result = models.completion_events.prepare(engine)
        elif options.action in {'watch-source-throughput','unwatch-source-throughput'}:
            result=models.source_series_driver.configure(engine,options.source_id,enable=options.action=='watch-source-throughput')
        elif options.action=='source-throughput-status':
            with engine.connect() as connection:
                result=models.source_series_driver.status(connection,models.state(connection),options.source_id)
        elif source_series_reference:
            if options.action=='source-throughput-comparison-status':
                with engine.connect() as connection:
                    result=models.source_series_reference.status(connection,models.state(connection),options.source_id)
            else:result=models.source_series_reference.configure(engine,options.source_id,
                cancel=options.action=='cancel-source-throughput-comparison')
        elif options.action == 'build-source-completion':
            result=models.source_completion_driver.request(engine,options.source_id,
                max_text_bytes=options.max_text_bytes if options.max_text_bytes is not None else completion_texts.DEFAULT_MAX_BYTES)
        elif options.action == 'cancel-source-completion':
            result=models.source_completion_driver.cancel(engine,options.source_id)
        elif options.action in {'watch-source-completion','unwatch-source-completion'}:
            result=models.source_completion_driver.watch.configure(engine,options.source_id,
                enable=options.action == 'watch-source-completion',max_text_bytes=options.max_text_bytes)
        elif options.action == 'source-completion-status':
            with engine.connect() as connection:
                result=models.source_completion_driver.status(connection,models.state(connection),options.source_id)
        elif options.action=='prepare-source-raw-tracking':
            from app import console_source_raw_preparation as preparation
            result=preparation.request(engine)
        elif options.action=='source-raw-tracking-status':
            from app import console_source_raw_preparation as preparation
            with engine.connect() as connection:result=preparation.status(connection,models.state(connection))
        elif source_closure:
            from app import console_source_raw_closure as closure
            if options.action=='source-raw-closure-status':
                with engine.connect() as connection:result=closure.status(connection,models.state(connection),options.source_id)
            else:result=closure.request(engine,options.source_id,cancel=options.action=='cancel-source-raw-closure',
                max_members=options.max_closure_members if options.max_closure_members is not None else closure.DEFAULT_MEMBERS)
        elif options.action in {'capture-source-completion-reference','cancel-source-completion-reference'}:
            from app import console_source_completion_reference as reference
            result=reference.configure(engine,options.source_id,
                cancel=options.action == 'cancel-source-completion-reference',
                max_bytes=options.max_report_bytes if options.max_report_bytes is not None else reference.originals.DEFAULT_BYTES)
        elif options.action == 'source-completion-reference-status':
            from app import console_source_completion_reference as reference
            with engine.connect() as connection:
                result=reference.status(connection,models.state(connection),options.source_id)
        elif options.action=='retry-source-completion-retention':
            result=models.source_completion_driver.retention.retry(engine,options.source_id,options.point_generation)
        elif options.action=='inspect-recovery-archive':
            result=archive_normalize.inspect_archive(engine,options.wave_id)
        elif options.action in archive_writers:
            result=archive_normalize.normalize(engine,options.wave_id,
                max_bytes=options.max_archive_bytes if options.max_archive_bytes is not None else archive_normalize.DEFAULT_MAX_BYTES,
                budget_seconds=options.archive_budget_seconds if options.archive_budget_seconds is not None else options.budget_seconds,
                rebuild=options.action=='rebuild-recovery-archive')
        elif options.action=='compare-recovery-report':
            result=archive_reference.compare_saved(engine,options.wave_id,
                max_bytes=options.max_archive_bytes if options.max_archive_bytes is not None else archive_normalize.DEFAULT_MAX_BYTES,
                budget_seconds=options.archive_budget_seconds if options.archive_budget_seconds is not None else options.budget_seconds)
        elif options.action=='compare-current-wave-report':
            result=wave_report_reference.compare_current(engine,options.wave_id,
                max_bytes=options.max_report_bytes if options.max_report_bytes is not None else wave_report_inputs.DEFAULT_BYTES,
                budget_seconds=options.report_budget_seconds if options.report_budget_seconds is not None else options.budget_seconds)
        elif text_work:
            result=completion_texts.normalize(engine, options.batch_id,
                max_bytes=options.max_text_bytes if options.max_text_bytes is not None else completion_texts.DEFAULT_MAX_BYTES,
                budget_seconds=options.budget_seconds)
        elif options.action in failure_actions:
            result=failure_artifacts.normalize(engine,options.item_id,
                max_bytes=options.max_failure_bytes if options.max_failure_bytes is not None else failure_artifacts.DEFAULT_MAX_BYTES,
                budget_seconds=options.failure_budget_seconds if options.failure_budget_seconds is not None else options.budget_seconds,
                rebuild=options.action=='rebuild-failure-evidence')
        else:
            with engine.connect() as connection:
                result = models.status_report(connection)
        print(json.dumps(result, default=str))
        if (options.action == 'validate-panel' and options.panel in models.panels.GLOBAL_OPERATIONAL_PANELS
                and not operational_validation_passed(result, options.panel, options.scope_id)):
            print('Panel comparison failed or returned incomplete evidence. Do not promote.', file=sys.stderr)
            return 3
        if (options.action in archive_work|failure_actions|report_work or report_panel or text_work) and result.get('state')in{'ADMISSION_REQUIRED','BUSY','MISMATCH'}:
            return 2 if result['state']=='ADMISSION_REQUIRED'else 3
        return 0
    except models.ProjectionUnavailable as error:
        print(str(error), file=sys.stderr)
        return 2
    except Exception as error:
        print(f"Projection operation failed ({type(error).__name__}); no provider details exposed", file=sys.stderr)
        return 3


if __name__ == "__main__":
    raise SystemExit(main())
