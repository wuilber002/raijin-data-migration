"""Automatic enrollment in the existing bounded shared producer lane.

No second consolidator, inventory aggregation, cloud call or reader promotion.
An explicit SUSPENDED state is never automatically resumed.
"""
from sqlalchemy import text, select
from app import console_read_models as producer, console_read_scope as scope
from app import executive_export_policy as policy, executive_exports as exports, host_resources, maintenance


class Admission:
    def __init__(self):
        self.probe = host_resources.Probe()
        self.paused = False
        self.sample = None

    def allowed(self):
        try:
            self.sample = self.probe.sample()
            self.paused = bool(host_resources.pressure(self.sample, resuming=self.paused))
        except host_resources.Unavailable:
            self.sample = None
            self.paused = True
        return not self.paused


def prepare(engine):
    """Arm capture/checkpoints only; never enumerate inventory in activation."""
    with exports.transaction(engine, readonly=True) as connection:
        if not policy.get(connection)['automatic_summaries']:
            return False
        current = producer.state(connection)
        if current['state'] == 'SUSPENDED':
            return False
        kind = scope.configuration(connection)['kind']
        if current['state'] != 'OFF' and kind == 'ALL':
            return False
        if connection.execute(text('SELECT id FROM migration_projects WHERE archived_at IS NULL ORDER BY id LIMIT 1')).first() is None:
            # Archived-only tenancies remain idle unless an explicit CSV request
            # or an admitted automation cycle actually needs their summary.
            manual=connection.execute(select(exports.jobs.c.id).where(exports.jobs.c.state.in_(exports.ACTIVE)).limit(1)).first()
            from app import executive_automation_store as scheduled
            work=connection.execute(select(scheduled.work.c.project_id).join(scheduled.config,
                scheduled.config.c.revision==scheduled.work.c.config_revision).where(
                scheduled.config.c.id==1,scheduled.config.c.par_encrypted.is_not(None),
                scheduled.work.c.state=='WAITING').limit(1)).first()
            from app import executive_report_store as reports
            combined=connection.execute(select(reports.jobs.c.id).where(reports.jobs.c.state=='BUILDING').limit(1)).first()
            if not manual and not work and not combined:
                return False
    token = maintenance.admit(engine, 'console-consolidator')
    if token is None:
        return False
    try:
        if current['state'] == 'OFF':
            producer.start_bootstrap(engine)
        else:
            producer.expand_bootstrap(engine)
        return True
    finally:
        maintenance.finish(engine, token, 'console-consolidator')
