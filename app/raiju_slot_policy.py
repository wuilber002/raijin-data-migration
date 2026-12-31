"""Single-process network budget. Caller holds the multipart lock."""


class Budget:
    def __init__(self):
        self.limit = 16
        self.reason = "bootstrap"
        self.start = None
        self.baseline = None
        self.previous = None
        self.rate = 0
        self.busy = False
        self.last = None

    def observe(self, now, workers, occupied, metrics, *, pressure=False):
        stamp = (now, workers, metrics["bytes"], metrics["errors"])
        if self.last is None or now - self.last > 90:
            self.__init__()
        self.last = now
        if self.start is None or self.start[1] != workers:
            # Don't attribute a change in Raiju count to a slot probe.
            self.start = stamp
            self.baseline = self.previous = None
            self.busy = False
        self.busy |= occupied >= self.limit * .75
        elapsed = now - self.start[0]
        if elapsed < 60:
            return
        self.rate = round((stamp[2] - self.start[2]) * 8 / elapsed / 1e6, 2)
        target = min(32, max(8, 4 * workers))
        if pressure or stamp[3] > self.start[3]:
            self.limit = max(8, self.limit - 8)
            self.reason = "pressure"
        elif self.baseline is not None and self.rate < self.baseline * 1.05:
            self.limit = self.previous
            self.reason = "probe_reverted"
        elif self.limit > target:
            self.limit = max(target, self.limit - 4)
            self.reason = "low_demand"
        elif self.rate > 0 and self.busy and self.limit < target:
            self.previous, self.baseline = self.limit, self.rate
            self.limit = min(target, self.limit + 4)
            self.reason = "probe"
            self.start, self.busy = stamp, False
            return
        else:
            self.reason = "hold"
        self.baseline = self.previous = None
        self.start, self.busy = stamp, False
