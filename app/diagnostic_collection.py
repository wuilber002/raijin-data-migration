"""Best-effort evidence, never an admission, maintenance status or recovery."""
from fastapi.encoders import jsonable_encoder
from sqlalchemy import select, text
from sqlalchemy.exc import SQLAlchemyError
import time
import re

from app import maintenance


class Collector:
    def __init__(self, session):
        self.session = session
        self.errors = {}
        self.coverage = {}

    def get(self, name, collect, *, database=True):
        started = time.monotonic()
        try:
            if database and self.session is not None and self.session.get_bind().dialect.name == 'postgresql':
                self.session.execute(text("SET LOCAL statement_timeout='2000ms'"))
                self.session.execute(text("SET LOCAL lock_timeout='250ms'"))
            from app.diagnostic_evidence import clean
            result = clean(jsonable_encoder(collect()))
            if isinstance(result, dict) and result.get('available') is False:
                self.errors[name] = dict(code='DATASET_UNAVAILABLE')
            return result
        except Exception as error:
            # Never serialize SQL, provider bodies, credentials or PAR URLs.
            result = dict(available=False, reason='DIAGNOSTIC_DATASET_UNAVAILABLE',
                          error_type=type(error).__name__)
            original = getattr(error, 'orig', None)
            code = getattr(original, 'sqlstate', None) or getattr(original, 'pgcode', None)
            if isinstance(code,str) and re.fullmatch('[0-9A-Z]{5}',code):
                result['sqlstate'] = code
            self.errors[name] = result
            return result
        finally:
            # Release table locks before the next dataset/network upload and
            # reset a failed transaction so one broken dataset cannot poison all.
            if database and self.session is not None:
                try:
                    self.session.rollback()
                except SQLAlchemyError:
                    self.errors[name] = dict(code='DATASET_CONNECTION_LOST')
                    try:
                        self.session.close()
                    except SQLAlchemyError:
                        pass
            self.coverage[name] = dict(elapsed_ms=round((time.monotonic()-started)*1000, 2),
                available=name not in self.errors)


def maintenance_snapshot(session):
    """Read evidence directly; status() could reconcile or advance the barrier."""
    connection = session.connection()
    current = connection.execute(select(maintenance.control).where(maintenance.control.c.id == 1)).mappings().first()
    workers = connection.execute(select(maintenance.participants)
        .order_by(maintenance.participants.c.component).limit(21)).mappings().all()
    operations = connection.execute(select(maintenance.operations)
        .order_by(maintenance.operations.c.started_at, maintenance.operations.c.id).limit(101)).mappings().all()
    return dict(available=True, control=dict(current) if current else None,
                workers=[dict(row) for row in workers[:20]], operations=[dict(row) for row in operations[:100]],
                operations_limit=100,operations_more=len(operations)>100,workers_limit=20,workers_more=len(workers)>20)
