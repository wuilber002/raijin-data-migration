import json
from test_raiju_ownership import owned, session, main
from app import raiju_throughput as samples


def test_expired_ownership_is_visible_only_for_fresh_active_attempt(session):
    _, _, item, task = owned(session)
    obj = session.get(main.ObjectRecord, item.object_id)
    obj.state = 'TRANSFERRING'
    now = obj.transfer_started_at = main.utcnow()
    session.commit()
    key = samples.identity(obj.id, now)
    row = dict(observed_at=now, mbps=81., rates=json.dumps({
        key:81., '_context':{key:{'wave_id':item.wave_id}}}))
    assert '_health' not in json.loads(samples.check_ownership(session, row)['rates'])
    item.lease_expires_at = now
    session.commit()
    samples.persist(session, samples.check_ownership(session, row))
    frame = main.current_lane_rate(session, now)
    assert frame['transfer_health']['ownership'] == 1
    assert frame['transfer_health']['ownership_keys'] == [key]
    assert frame['transfer_observed_waves'] == {key:item.wave_id}
    assert frame['transfer_worker_rates'] == {key:81.}
    from datetime import timedelta
    assert not main.current_lane_rate(session, now + timedelta(seconds=16))['transfer_observed_waves']
