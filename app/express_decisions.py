"""Audit only actual scheduling turns. Advisory probes never write."""
from datetime import timedelta

from sqlalchemy import BigInteger, Column, DateTime, Index, MetaData, String, Table, select

from app.console_read_facts import timestamp

metadata = MetaData()
history = Table('express_dispatch_decisions', metadata,
    Column('id', BigInteger, primary_key=True),
    Column('wave_id', BigInteger, nullable=False),
    Column('queue_item_id', BigInteger, nullable=False),
    Column('reason', String(48), nullable=False),
    Column('observed_at', DateTime(timezone=True), nullable=False))
Index('ix_express_dispatch_wave', history.c.wave_id, history.c.observed_at.desc(), history.c.id.desc())


def record(session, wave_id, item_id, reason, at):
    c = history.c
    if reason != 'RESERVED':
        last = session.execute(select(c.queue_item_id, c.reason, c.observed_at)
            .where(c.wave_id == wave_id).order_by(c.observed_at.desc(), c.id.desc()).limit(1)).first()
        if last and last.queue_item_id == item_id and last.reason == reason and (
                timestamp(at) - timestamp(last.observed_at) < timedelta(seconds=30)):
            return
    session.execute(history.insert().values(wave_id=wave_id, queue_item_id=item_id,
                                            reason=reason, observed_at=at))


def idle(session, decision):
    """No task was claimed. Discard the scheduler transaction before logging."""
    from app import maintenance
    session.rollback()
    if not maintenance.locked_control(session.connection(), shared=True)['active']:
        record(session, *decision)
        session.commit()


def latest(connection, waves):
    """One indexed seek per wave in one SQL round trip; no event history scan."""
    from app.main import Wave
    if not waves:
        return {}
    c = history.c
    newest = select(c.id).where(c.wave_id == Wave.id).order_by(
        c.observed_at.desc(), c.id.desc()).limit(1).correlate(Wave).scalar_subquery()
    rows = connection.execute(select(Wave.id, c.reason, c.observed_at, c.queue_item_id)
        .select_from(Wave).join(history, c.id == newest).where(Wave.id.in_(waves)))
    return {wave: dict(wave_id=wave, reason=reason, observed_at=timestamp(at), item_id=item)
            for wave, reason, at, item in rows}
