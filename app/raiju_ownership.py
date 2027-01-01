"""Short, independent transactions for the single-VM transfer executor."""
from contextvars import ContextVar
from datetime import timedelta
from threading import Event, Lock, Thread

from sqlalchemy import select, text, tuple_, update

from app.main import Task, TransferQueueItem as Item, utcnow


class LostLease(RuntimeError):
    pass


current = ContextVar("raiju_claim", default=None)


def limits(db):
    if db.get_bind().dialect.name == "postgresql":
        db.execute(text("SET LOCAL lock_timeout='250ms'"))
        db.execute(text("SET LOCAL statement_timeout='1500ms'"))


class Heartbeat:
    def __init__(self, sessions, owner, seconds):
        self.sessions, self.owner, self.seconds = sessions, owner, seconds
        self.lock, self.stop = Lock(), Event()
        self.items = {}
        self.anchor = None
        self.thread = Thread(target=self.run, daemon=True, name="raiju-lane-heartbeat")

    def track(self, item, task):
        claim = (item.id, item.lease_token, item.object_id, task.id, task.attempts)
        with self.lock:
            self.items[item.id] = claim
        return claim

    def forget(self, key):
        with self.lock:
            self.items.pop(key, None)

    def renew(self):
        with self.lock:
            claims = list(self.items.values())
        tasks = {(c[3], c[4]) for c in claims}
        if self.anchor:
            tasks.add(self.anchor)
        if not tasks:
            return
        # One table per transaction: no task lock while waiting for an
        # item or its projection. Coalesce renewals, not state changes.
        for model, predicate in (
            (Task, (Task.kind == 'TRANSFER_CONTINUOUS', Task.state == 'RUNNING',
                    Task.worker_id == self.owner, tuple_(Task.id, Task.attempts).in_(
                        sorted(tasks)))),
            (Item, (Item.state == 'LEASED', Item.lease_owner == self.owner,
                    tuple_(Item.id, Item.lease_token, Item.object_id).in_([c[:3] for c in claims]))),
        ):
            if model is Item and not claims:
                continue
            try:
                with self.sessions() as db:
                    limits(db)
                    now = utcnow()
                    due = model.lease_expires_at <= now + timedelta(seconds=self.seconds * 2 / 3)
                    db.execute(update(model).where(*predicate, model.lease_expires_at > now, due)
                               .values(lease_expires_at=now + timedelta(seconds=self.seconds))
                               .execution_options(synchronize_session=False))
                    db.commit()
            except Exception as exc:
                print('RAIJU_HEARTBEAT_RETRY', model.__tablename__, type(exc).__name__, flush=True)

    def run(self):
        while not self.stop.wait(min(15, max(.25, self.seconds / 6))):
            self.renew()

    def __enter__(self):
        self.thread.start()
        return self

    def __exit__(self, *_):
        self.stop.set()
        self.thread.join()

    def check(self, claim):
        key, token, obj, task, attempt = claim
        with self.sessions() as db:
            limits(db)
            record = db.execute(select(Item.lease_expires_at, Task.lease_expires_at)
                .select_from(Item).join(Task, Task.id == task)
                .where(Item.id == key, Item.object_id == obj, Item.lease_token == token,
                       Item.state == 'LEASED', Item.lease_owner == self.owner,
                       Task.attempts == attempt, Task.state == 'RUNNING',
                       Task.worker_id == self.owner)).first()
        now = utcnow()
        if not record or not token or any(not at or (
                at if at.tzinfo else at.replace(tzinfo=now.tzinfo)) <= now for at in record):
            raise LostLease("RAIJU_LEASE_LOST")

    def bind(self, claim, fn):
        def execute(*args, **kwargs):
            context = current.set(lambda: self.check(claim))
            try:
                return fn(*args, **kwargs)
            finally:
                current.reset(context)
        return execute


def fence():
    # Capture the closure on the file thread; part threads don't inherit context.
    return current.get() or (lambda: None)
