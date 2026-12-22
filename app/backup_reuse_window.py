"""Maintenance identity checks for future safe backup reuse.

An identical window is necessary but is not evidence of an unchanged DB.
No update is authorized by this module.
"""
import re

from sqlalchemy import select

from app import maintenance


def current_window(connection):
    """Acquire the shared maintenance barrier and inspect the active window."""
    control = maintenance.locked_control(connection, shared=True)
    identity, generation = control.get('execution_id'), control.get('generation')
    if (control.get('active') is not True or control.get('state') not in {'QUIESCENT', 'UPDATING'}
            or not isinstance(identity, str) or not re.fullmatch(r'[0-9a-f]{32}', identity)
            or type(generation) is not int or generation < 1):
        return None
    row = connection.execute(select(maintenance.runs.c.id, maintenance.runs.c.generation,
        maintenance.runs.c.ended_at).where(maintenance.runs.c.id == identity)).mappings().first()
    if not row or row['generation'] != generation or row['ended_at'] is not None:
        return None
    return {'execution_id': identity, 'generation': generation}


def same_window(connection, receipt):
    """Missing or malformed receipts fail closed; they are never reconstructed."""
    if (not isinstance(receipt, dict) or set(receipt) != {'execution_id', 'generation'}
            or not isinstance(receipt['execution_id'], str)
            or not re.fullmatch(r'[0-9a-f]{32}', receipt['execution_id'])
            or type(receipt['generation']) is not int or receipt['generation'] < 1):
        return False
    return current_window(connection) == receipt
