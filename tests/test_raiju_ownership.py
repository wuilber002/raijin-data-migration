from datetime import timedelta

import pytest
from sqlalchemy.orm import sessionmaker
from test_restored_transfer_priority import session, queued, main
from app.raiju_ownership import Heartbeat, LostLease, fence


def owned(db):
    _, wave, obj, item = queued(db, 'physical')
    expiry = main.utcnow() + timedelta(seconds=30)
    task = main.Task(wave_id=wave.id, kind='TRANSFER_CONTINUOUS', state='RUNNING',
                     worker_id='owner', attempts=2, lease_expires_at=expiry)
    db.add(task)
    item.state, item.lease_owner, item.lease_token = 'LEASED', 'owner', 'first'
    item.lease_expires_at = expiry
    db.commit()
    beat = Heartbeat(sessionmaker(bind=db.get_bind()), 'owner', 300)
    return beat, beat.track(item, task), item, task


def test_orphan_requires_expired_task_and_no_live_item(session):
    from app.raiju_ownership import recover_orphan
    _, _, item, task = owned(session)
    now = main.utcnow()
    task.wave.planner_mode = 'P0_IMPORT'
    assert not recover_orphan(session, item.wave_id, now)
    task.lease_expires_at = now - timedelta(seconds=1)
    assert not recover_orphan(session, item.wave_id, now)
    item.lease_expires_at = task.lease_expires_at
    assert recover_orphan(session, item.wave_id, now)
    assert task.state == 'READY' and not task.worker_id and task.attempts == 2
    assert not recover_orphan(session, item.wave_id, now)


def test_dispatch_retry_is_bounded():
    from types import SimpleNamespace
    from app.raiju_ownership import retry_cycle
    error = SimpleNamespace(orig=SimpleNamespace(sqlstate='40P01'))
    assert retry_cycle(error, 2) and not retry_cycle(error, 3)
    assert not retry_cycle(ValueError(), 0)


def test_independent_renewal_is_coalesced(session):
    beat, claim, item, task = owned(session)
    beat.renew()
    session.expire_all()
    dates = item.lease_expires_at, task.lease_expires_at
    assert min(x.timestamp() for x in dates) > main.utcnow().timestamp() + 240
    session.commit()
    beat.renew()
    session.expire_all()
    assert dates == (item.lease_expires_at, task.lease_expires_at)
    beat.bind(claim, lambda: fence()())()


@pytest.mark.parametrize('change', ['expired', 'token', 'owner', 'attempt'])
def test_no_new_part_after_reclaim(session, change):
    beat, claim, item, task = owned(session)
    check = beat.bind(claim, fence)()
    check()
    if change == 'expired':
        item.lease_expires_at = main.utcnow() - timedelta(seconds=1)
    elif change == 'token':
        item.lease_token = 'replacement'
    elif change == 'owner':
        item.lease_owner = 'other'
    else:
        task.attempts += 1
    session.commit()
    expiry = item.lease_expires_at
    beat.renew()
    session.refresh(item)
    assert item.lease_expires_at.replace(tzinfo=None) == expiry.replace(tzinfo=None)
    with pytest.raises(LostLease):
        check()
