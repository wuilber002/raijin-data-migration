"""Short, independent transactions for the single-VM transfer executor."""
from contextvars import ContextVar
from datetime import timedelta
from threading import Event, Lock, Thread

from sqlalchemy import select, text, tuple_, update

from app.main import Task, TransferQueueItem as Item, utcnow


def recover_orphan(db, wave_id, now):
    """Caller has excluded local futures and selected the active P0 wave."""
    from app.main import Wave
    from app.express_import_authority import COPY_STATES
    from sqlalchemy import or_
    live = select(Item.id).where(Item.wave_id == wave_id, Item.state == 'LEASED',
        or_(Item.lease_expires_at.is_(None), Item.lease_expires_at > now)).exists()
    stale = db.scalar(select(Task).join(Wave).where(Task.wave_id == wave_id,
        Wave.planner_mode == 'P0_IMPORT', Wave.status.in_(COPY_STATES),
        Task.kind == 'TRANSFER_CONTINUOUS', Task.state == 'RUNNING',
        Task.lease_expires_at <= now, ~live).order_by(Task.id).limit(1)
        .with_for_update(of=Task, skip_locked=True).execution_options(populate_existing=True))
    if stale is None:
        return False
    stale.state, stale.available_at = 'READY', now
    stale.worker_id = stale.lease_expires_at = None
    db.flush()
    return True


def retry_cycle(error, failures):
    original = getattr(error, 'orig', None)
    code = getattr(original, 'sqlstate', None) or getattr(original, 'pgcode', None)
    return failures < 3 and code in ('40P01', '40001', '55P03')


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
        self.interrupted = Event()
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
                    if model is Item:
                        live = set(db.execute(select(Task.id, Task.attempts).where(
                            Task.kind == 'TRANSFER_CONTINUOUS', Task.worker_id == self.owner,
                            Task.state == 'RUNNING', Task.lease_expires_at > now,
                            Task.id.in_([key for key, _ in tasks]))).tuples())
                        eligible = [c[0] for c in claims if c[3:] in live]
                        if not eligible:
                            continue
                        predicate = (*predicate, Item.id.in_(eligible))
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
        if self.interrupted.is_set():
            raise LostLease('RAIJU_DISPATCH_INTERRUPTED')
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
