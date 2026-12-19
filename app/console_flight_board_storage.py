"""Inactive storage envelope for the private durable board comparison.

This module is an explicit migration/admin boundary.  Installing the empty
tables does not create work, hooks, routes, subscriptions or reader approval.
Partial storage is never repaired implicitly because it could belong to an
unknown protocol or an interrupted external experiment.
"""
from sqlalchemy import inspect, select

from app import console_flight_board_attempt_jobs as attempts
from app import console_flight_board_attempt_verify as attempt_verify
from app import console_flight_board_composition as composition
from app import console_flight_board_control as control
from app import console_flight_board_reference_jobs as objects
from app import console_flight_board_requests as requests
from app import console_flight_board_task_jobs as tasks
from app import console_flight_board_task_verify as task_verify
from app import console_source_raw_epochs as raw


DATA_TABLES = (objects.jobs, attempts.jobs, attempt_verify.verifications,
          tasks.jobs, task_verify.verifications, composition.manifests,
          requests.requests)
TABLES = (*DATA_TABLES, control.settings)


def preflight(connection, *, mandatory=False):
    """Validate the complete inactive envelope without creating or repairing."""
    catalog = inspect(connection)
    present = [catalog.has_table(table.name) for table in TABLES]
    if not any(present):
        if mandatory:
            raise raw.Unavailable('BOARD_PRIVATE_STORAGE_UNAVAILABLE')
        return False
    if not all(present):
        raise raw.Unavailable('BOARD_PRIVATE_STORAGE_INCOMPATIBLE')
    objects._require_storage(connection, include_object=True,
                             include_attempts=True)
    tasks._require_storage(connection, include_verification=True)
    composition.preflight(connection, mandatory=True)
    requests.preflight(connection, mandatory=True)
    control.preflight(connection, mandatory=True)
    return True


def install_inactive(connection):
    """Create only a wholly absent envelope, then validate it fail-closed."""
    if preflight(connection):
        return False
    for metadata in (objects.metadata, attempts.metadata,
                     attempt_verify.metadata, tasks.metadata,
                     task_verify.metadata, composition.metadata,
                     requests.metadata):
        metadata.create_all(connection)
    control.install_inactive(connection)
    preflight(connection, mandatory=True)
    return True


def empty(connection):
    """Prove that installation did not enroll private work or evidence."""
    preflight(connection, mandatory=True)
    return (all(connection.execute(select(table).limit(1)).first() is None
                for table in DATA_TABLES)
            and control.get(connection)['mode'] == 'DISABLED')
