"""One bounded permission probe per worker turn; no execution on import."""
import uuid
import threading
from datetime import datetime, timezone

from sqlalchemy import or_, select

from app import aws_permission_jobs as jobs, maintenance


def classify_checks(checks):
    """Transport failures cannot establish whether AWS authorizes an action."""
    network_errors = {'ConnectTimeoutError', 'ReadTimeoutError', 'EndpointConnectionError',
                      'ConnectionClosedError', 'SSLError', 'ProxyConnectionError',
                      'ConnectionError', 'TimeoutError'}
    for check in checks:
        evidence = check.get('evidence') or {}
        no_aws_response = evidence.get('exception') and not evidence.get('aws_code') and not evidence.get('http_status')
        if check.get('status') == 'FAILED' and (evidence.get('exception') in network_errors or no_aws_response):
            check['status'] = 'UNKNOWN'
            evidence['classification'] = ('NETWORK_UNAVAILABLE' if evidence.get('exception') in network_errors
                                          else 'NO_AWS_RESPONSE')
    return checks


def run_one(session):
    # Imported lazily because real_worker and main share the application models.
    from app import main
    now = datetime.now(timezone.utc)
    if maintenance.locked_control(session.connection(), shared=True)['active']:
        session.rollback()
        return False
    candidate = session.execute(select(jobs.jobs.c.id).where(or_(
        jobs.jobs.c.state == 'QUEUED',
        (jobs.jobs.c.state == 'RUNNING') & (jobs.jobs.c.lease_until < now),
    )).order_by(jobs.jobs.c.created_at, jobs.jobs.c.id).limit(1)).scalar_one_or_none()
    if candidate is None:
        session.rollback()
        return False
    owner = uuid.uuid4().hex
    claimed = jobs.claim(session.connection(), candidate, owner, now=now, lease_seconds=120)
    session.commit()
    if not claimed:
        return False
    stop_heartbeat = threading.Event()
    bind = session.get_bind()
    def heartbeat():
        while not stop_heartbeat.wait(30):
            try:
                with bind.begin() as connection:
                    if not jobs.renew(connection, candidate, owner):
                        return
            except Exception:
                # The lease must expire if the database cannot confirm it.
                return
    thread = threading.Thread(target=heartbeat, name='aws-permission-lease', daemon=True)
    thread.start()
    try:
        try:
            row = session.execute(select(jobs.jobs).where(jobs.jobs.c.id == candidate)).mappings().one()
            project = session.get(main.MigrationProject, row['project_id'])
            source = session.get(main.Source, row['source_id'])
            valid = (project is not None and source is not None and source.archived_at is None
                     and source.migration_project_id == project.id
                     and main.aws_permission_probe_fingerprint(source) == row['context_fingerprint'])
            if not valid:
                result = {'status': 'UNKNOWN', 'reason': 'CONFIGURATION_CHANGED'}
            elif row['scope'] == 'CONNECTION' and not main.source_permission_route_ready(source):
                result = {'status': 'UNKNOWN', 'reason': 'REGION_ALIGNMENT_REQUIRED'}
            else:
                if row['scope'] == 'CONNECTION':
                    if row['permission'] == 's3:PutObject':
                        from app.aws_permission_probes import CONFIRMED_PUT_MARKER
                        approved_id = candidate if row['prefix'] == CONFIRMED_PUT_MARKER else None
                        report, _, _, _ = main.project_connection_aws_permission_report(
                            source.aws_connection, [source], permission=row['permission'], put_probe_id=approved_id)
                    else:
                        report, _, _, _ = main.project_connection_aws_permission_report(
                            source.aws_connection, [source], permission=row['permission'])
                else:
                    report = main.project_source_aws_permission_report(session, source,
                        permission=row['permission'], prefix=row['prefix'])
                session.expire_all()
                source = session.get(main.Source, row['source_id'])
                valid = (source is not None and source.archived_at is None and source.migration_project_id == row['project_id']
                         and main.aws_permission_probe_fingerprint(source) == row['context_fingerprint'])
                result = {'status': 'COMPLETED', 'checks': classify_checks(report['checks'])} if valid else {
                    'status': 'UNKNOWN', 'reason': 'CONFIGURATION_CHANGED'}
        except Exception:
            # Do not serialize exception strings: SDK messages may contain secrets.
            session.rollback()
            result = {'status': 'UNKNOWN', 'reason': 'PROBE_EXECUTION_ERROR'}
        jobs.finish(session.connection(), candidate, owner, result)
        session.commit()
    finally:
        stop_heartbeat.set()
        thread.join(timeout=1)
    return True
