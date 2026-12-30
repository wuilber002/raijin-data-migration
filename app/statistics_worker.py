"""Raikō::Kei: single statistics producer, independent of controller/cloud I/O."""
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import signal
from threading import Event
from sqlalchemy import create_engine

from app import console_read_worker

ROLE = 'raikou-kei'


def write_heartbeat(state):
    path = Path(os.getenv('RAIJIN_COMPONENT_HEARTBEAT_FILE', '/run/platform-status/raikou-kei.json'))
    # Heartbeat failure must invalidate readiness, not silently leave a stale
    # successful file while the producer continues performing work.
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix('.tmp')
    temporary.write_text(json.dumps(dict(component=ROLE, state=state,
        revision=os.getenv('RAIJIN_BUILD_REVISION', 'unknown'),
        capabilities=['STATISTICS_PRODUCER'],
        updated_at=datetime.now(timezone.utc).isoformat())), encoding='utf-8')
    temporary.replace(path)


def create_statistics_engine(domain_engine):
    # A dedicated process must not inherit the Raiju 20+4 connection ceiling.
    # No cross-unit transaction state, snapshot or SQLAlchemy pool is shared.
    options = dict(pool_pre_ping=True)
    if domain_engine.dialect.name == 'postgresql':
        options.update(pool_size=2, max_overflow=0, pool_timeout=5,
            connect_args=dict(application_name=ROLE, connect_timeout=5,
                options='-c statement_timeout=5000 -c lock_timeout=1000'))
    return create_engine(domain_engine.url, **options)


def main(*, flight_generation=None):
    from app.main import engine as domain_engine
    engine = create_statistics_engine(domain_engine)
    stop = Event()
    def shutdown(_signal, _frame):
        stop.set()
    signal.signal(signal.SIGTERM, shutdown)
    signal.signal(signal.SIGINT, shutdown)
    exit_code = 0
    totals_worker = None
    try:
        write_heartbeat('STARTING')
        if flight_generation is None:
            from app import wave_configuration_totals
            totals_worker = wave_configuration_totals.start(engine, stop)
        console_read_worker.start(engine, mode='producer', stop=stop,
            boundary=write_heartbeat, blocking=True, _flight_scope=flight_generation)
    except Exception as error:
        # In particular, a failed final maintenance acknowledgement must not
        # emit SQL, parameters or provider credentials in an unhandled traceback.
        print('statistics worker stopped: '+console_read_worker.console_read_models.safe_error_code(error),flush=True)
        exit_code = 1
    finally:
        stop.set()
        if totals_worker:
            totals_worker.join()
        try:
            write_heartbeat('STOPPED')
        except Exception as error:
            print('statistics heartbeat failed: '+type(error).__name__,flush=True)
            exit_code = 1
        finally:
            engine.dispose()
    return exit_code


def cli(argv=None):
    import argparse
    import re

    def generation(value):
        if not re.fullmatch('[0-9a-f]{32}', value):
            raise argparse.ArgumentTypeError('Expected a private timeline generation (32 hex digits)')
        return value

    parser = argparse.ArgumentParser(allow_abbrev=False)
    parser.add_argument('--resume-private-timeline', type=generation,
                        help='Resume one enrolled generation in the existing producer; no promotion')
    options = parser.parse_args(argv)
    return main(flight_generation=options.resume_private_timeline)


if __name__ == '__main__':
    raise SystemExit(cli())
