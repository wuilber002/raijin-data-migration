"""Bounded P0 file ledger. The database still fences each provider grant."""
from collections import deque
from contextlib import contextmanager
from math import isfinite
from threading import Condition


def permits_peer(leases, wave_id, slots, budget, accounted):
    peers = [row for row in leases if row.is_express]
    if not peers:
        return True
    if len(peers) != 1 or slots < 4 or len(leases) >= slots or not wave_id:
        return False
    peer = peers[0]
    if (peer.wave_id != wave_id or peer.restore_expires_at is not None
            or not peer.dispatch_batch_id or accounted.get(str(peer.id)) != peer.dispatch_batch_id):
        return False
    free = budget.get('free_mbps')
    slack = budget.get('minimum_slack_seconds')
    return (budget.get('reason') == 'OBSERVED' and budget.get('healthy_samples') == 2
            and type(free) in (float, int) and isfinite(free) and free >= 200
            and (slack is None and budget.get('windows') == [] or
                 type(slack) in (float, int) and isfinite(slack) and slack >= 3600))


class Turns:
    """FIFO within the dispatcher; never substitute this for the SQL fence."""
    def __init__(self):
        self.condition = Condition()
        self.queue = deque()

    @contextmanager
    def take(self, timeout=10):
        from app.express_window_reservation import WindowUnavailable
        ticket = object()
        with self.condition:
            self.queue.append(ticket)
        try:
            with self.condition:
                if not self.condition.wait_for(lambda: self.queue[0] is ticket, timeout):
                    raise WindowUnavailable('WINDOW_ALREADY_RESERVED')
            yield
        finally:
            with self.condition:
                self.queue.remove(ticket)
                self.condition.notify_all()


turns = Turns()
