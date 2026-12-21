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
