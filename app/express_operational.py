"""Private publication on the durable input clock, independent of UI jobs."""
from fastapi.encoders import jsonable_encoder


def publish(connection, control, version, stamp):
    from app import console_read_models as models, console_read_panels as panels
    from app import express_priority, express_queue, main, restore_slack
    tenant = control['tenant_id']
    if (not control['baseline_complete'] or control['state'] != 'SHADOW'
            or version <= control['version'] or not express_priority.protect_restores(connection)
            or models.membership.panel_blocked(connection, tenant, 'observability', 0)):
        return False
    saved = False
    with restore_slack.isolated(connection, 'operational'):
        with panels.building(connection, tenant) as view, panels.at_time(stamp):
            forecast = main.global_continuous_lane_forecast(view.session, now=stamp)
            budget = restore_slack.prepare(view, forecast, stamp, control['generation'])
            models._store(connection, control, restore_slack.SCOPE, 0, version,
                          jsonable_encoder(budget), computed_at=stamp)
            with restore_slack.isolated(connection, 'operational-queue'):
                queue = express_queue.prepare(view, budget, stamp)
                if queue is not None:
                    models._store(connection, control, express_queue.SCOPE, 0, version,
                                  jsonable_encoder(queue), computed_at=stamp)
        saved = True
    if not saved:
        models._store(connection, control, restore_slack.FAILURE_SCOPE, 0, version,
                      dict(failed_version=version), computed_at=stamp)
    return True
