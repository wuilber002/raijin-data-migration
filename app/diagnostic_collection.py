"""Best-effort evidence, never an admission, maintenance status or recovery."""
from fastapi.encoders import jsonable_encoder
from sqlalchemy import select, text
from sqlalchemy.exc import SQLAlchemyError

from app import maintenance


class Collector:
    def __init__(self, session):
        self.session = session
        self.errors = {}

    def get(self, name, collect, *, database=True):
        try:
            if database and self.session is not None and self.session.get_bind().dialect.name == 'postgresql':
                self.session.execute(text("SET LOCAL statement_timeout='2000ms'"))
                self.session.execute(text("SET LOCAL lock_timeout='250ms'"))
            result = jsonable_encoder(collect())
            if isinstance(result, dict) and result.get('available') is False:
                self.errors[name] = dict(code='DATASET_UNAVAILABLE')
            return result
        except Exception as error:
            # Never serialize SQL, provider bodies, credentials or PAR URLs.
            result = dict(available=False, reason='DIAGNOSTIC_DATASET_UNAVAILABLE',
                          error_type=type(error).__name__)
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


def maintenance_snapshot(session):
    """Read evidence directly; status() could reconcile or advance the barrier."""
    connection = session.connection()
    current = connection.execute(select(maintenance.control).where(maintenance.control.c.id == 1)).mappings().first()
    workers = connection.execute(select(maintenance.participants)
        .order_by(maintenance.participants.c.component).limit(20)).mappings().all()
    operations = connection.execute(select(maintenance.operations)
        .order_by(maintenance.operations.c.started_at, maintenance.operations.c.id).limit(100)).mappings().all()
    return dict(available=True, control=dict(current) if current else None,
                workers=[dict(row) for row in workers], operations=[dict(row) for row in operations],
                operations_limit=100)
