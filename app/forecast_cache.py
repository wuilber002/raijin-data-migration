"""Per-controller, bounded memo of read-only PostgreSQL history, never ORM rows."""
from collections import OrderedDict
from copy import deepcopy
from threading import Lock


class ForecastCache:
    def __init__(self, limit=16, reuse_seconds=20):
        self.entries = OrderedDict()
        self.limit = limit
        self.reuse_seconds = reuse_seconds
        self.lock = Lock()
        self.deferrals = OrderedDict()

    def read_allowed(self, key, guard, now):
        with self.lock:
            prior = self.deferrals.get(key)
            if prior and prior['guard'] != guard:
                self.deferrals.pop(key)
                prior = None
            return not prior or now >= prior['until']

    def defer_read(self, key, guard, now):
        """Bound failed history reads, never transfer admission."""
        with self.lock:
            prior = self.deferrals.pop(key, None)
            attempts = min(5, prior['attempts']+1) if prior and prior['guard'] == guard else 1
            self.deferrals[key] = dict(guard=deepcopy(guard), attempts=attempts,
                                      until=now+min(300, 15*2**attempts))
            while len(self.deferrals) > self.limit:
                self.deferrals.popitem(last=False)

    def read_succeeded(self, key):
        with self.lock:
            self.deferrals.pop(key, None)

    def previous(self, key, now):
        with self.lock:
            entry = self.entries.get(key)
            if not entry or not 0 <= now - entry['started'] < self.reuse_seconds:
                return None
            return deepcopy(entry)

    def remember(self, key, entry):
        with self.lock:
            if key in self.entries and self.entries[key]['started'] > entry['started']:
                return
            self.entries[key] = deepcopy(entry)
            self.entries.move_to_end(key)
            while len(self.entries) > self.limit:
                self.entries.popitem(last=False)


history = ForecastCache()
