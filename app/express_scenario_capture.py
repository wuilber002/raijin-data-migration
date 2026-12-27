"""Capture one global Express comparison window without changing the lane."""
import argparse
import json
import sys
import time

from sqlalchemy import text
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.orm import Session

from app import express_delivery_evidence as evidence, express_lane_comparison as comparison
from app import express_dispatch_control, express_grant_observation
from app import express_shadow as shadow, runtime_context
from app.console_read_models import now
from app.express_calibration import stamp
from app.express_sample_contract import unique_fields


def identity():
    return comparison.reader_identity(runtime_context.RAIJIN_BUILD_REVISION, runtime_context.boot_identity())


def control_point(engine):
    """Read effective dispatch and redacted records from the same snapshot."""
    try:
        with Session(engine) as session:
            session.execute(text('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY'))
            session.execute(text("SET LOCAL statement_timeout = '1500ms'"))
            session.execute(text("SET LOCAL lock_timeout = '250ms'"))
            grants = express_grant_observation.snapshot(session.connection())
            active = express_dispatch_control.active_revision(session)
            return dict(grants=grants, active_dispatch_revision=active)
    except SQLAlchemyError:
        return None


def observe(engine, reader):
    backlog = None

    def midpoint():
        nonlocal backlog
        backlog = evidence.measure_backlog(engine)
        backlog.update(build_revision=reader[0], boot_id=reader[1])

    # The history interval extends half a slot beyond each outer poll.
    # Bracket the entire interval, not only the 600 seconds between polls.
    before = control_point(engine)
    before_at = now()
    time.sleep(comparison.CAPTURE_INTERVAL / 2)
    report = shadow.collect(engine, comparison.CAPTURE_POLLS, comparison.CAPTURE_INTERVAL,
                            explain=True, on_midpoint=midpoint)
    start, end = comparison.capture_window(report)
    remaining = (end - now()).total_seconds()
    if remaining > comparison.CAPTURE_INTERVAL:
        raise ValueError('Observer clock changed')
    if remaining > 0:
        time.sleep(remaining)
    after_at = now()
    report['scenario_controls'] = dict(before_at=before_at.isoformat(), after_at=after_at.isoformat(),
                                       before=before, after=control_point(engine))
    return dict(format=comparison.CAPTURE_FORMAT, pilot_authorized=False,
                start=start.isoformat(), end=end.isoformat(), shadow=report,
                backlog=backlog, delivery=None, dispatch=None)


def capture(engine, previous=None):
    if engine.dialect.name != 'postgresql':
        raise ValueError('Expected PostgreSQL')
    reader = identity()
    data = observe(engine, reader) if previous is None else dict(previous)
    _, _, _, observer = comparison.capture_reports(data, refresh=True)
    if reader != (observer['build_revision'], observer['boot_id']) or reader != identity():
        raise ValueError('Reader changed')
    start, end = stamp(data['start']), stamp(data['end'])
    if end > now():
        raise ValueError('Unfinished window')
    # Active segments often close later. Re-read only the original finished
    # interval, never regenerate or relabel the past queue or restore sample.
    for key, measure in (('delivery', evidence.measure), ('dispatch', evidence.measure_dispatches)):
        try:
            report = measure(engine, start, end)
        except SQLAlchemyError:
            # Preserve the non-repeatable measurements on a local timeout.
            data[key] = None
        else:
            data[key] = dict(report, build_revision=reader[0], boot_id=reader[1])
    if reader != identity():
        raise ValueError('Reader changed')
    return data


def review(data):
    """Tell the operator which measurements cannot be replaced later."""
    if data['backlog']['status'] != 'OBSERVED':
        return 'Review the backlog. A new observation is needed for a complete global snapshot.'
    observer = data['shadow']
    if comparison.control_coverage(observer, stamp(data['start']), stamp(data['end']))['gaps']:
        return 'Review Express controls. A new observation is needed; refresh cannot replace live evidence.'
    if (observer['diagnostics']['restore_slack']['unavailable_polls']
            or observer['diagnostics']['interrupted_poll_gaps'] or observer['poll_read_timing']['overruns']):
        return 'Review observer gaps. Historical refresh cannot recover missing restore measurements.'
    if data['delivery'] is None or data['dispatch'] is None:
        return 'Historical read unavailable. Retry this capture with --refresh.'
    reports = comparison.capture_reports(data)
    try:
        _, _, summary = comparison.scenario(reports)
    except comparison.IncompatibleEvidence:
        return 'Review incomplete reports. For open transfers, use --refresh after finalization.'
    if summary['restore_slack']['interrupted']:
        return 'Interrupted polling. Take a new observation.'
    if summary['empty_reports']:
        return 'No completed work or dispatch intervals. Check activity in this window.'
    return None


def run(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--refresh', action='store_true',
                        help='Read a previous capture from stdin and refresh only its historical reports.')
    args = parser.parse_args(argv)
    from app.main import engine

    try:
        previous = None
        if args.refresh:
            raw = sys.stdin.buffer.read(comparison.MAX_INPUT + 1)
            if len(raw) > comparison.MAX_INPUT:
                raise ValueError('Oversized capture')
            previous = json.loads(raw, object_pairs_hook=unique_fields)
            if not isinstance(previous, dict):
                raise ValueError('Expected a capture')
        data = capture(engine, previous)
        raw = json.dumps(data, allow_nan=False, separators=(',', ':'))
        if len(raw) + 1 > comparison.MAX_INPUT:
            raise ValueError('Oversized capture')
        issue = review(data)
    except (SQLAlchemyError, OSError, ValueError, KeyError, AttributeError, TypeError, OverflowError, RecursionError):
        print('Capture unavailable. Check PostgreSQL, reader build, boot and window coverage.', file=sys.stderr)
        return 2
    print(raw)
    if issue:
        print(issue, file=sys.stderr)
        return 1
    return 0


if __name__ == '__main__':
    raise SystemExit(run())
