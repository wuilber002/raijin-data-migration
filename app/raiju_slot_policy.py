"""Single-process network budget. Caller holds the multipart lock."""


class Budget:
    INITIAL, MINIMUM, MAXIMUM = 16, 8, 32
    PER_WORKER = 4
    WINDOW_SECONDS, COOLDOWN_SECONDS = 60, 120
    MIN_GAIN = 1.05
    BUSY_RATIO = .75
    LATENCY_RATIO = 1.5

    def __init__(self):
        self.limit = self.INITIAL
        self.reason = "bootstrap"
        self.start = None
        self.baseline = None
        self.previous = None
        self.rate = 0
        self.busy = False
        self.last = None
        self.latency = None
        self.cooldown = 0

    def observe(self, now, workers, occupied, metrics, *, pressure=False):
        stamp = (now, workers, metrics["bytes"], metrics["errors"] + metrics.get("retries", 0),
                 metrics.get("download_ms", 0) + metrics.get("upload_ms", 0),
                 metrics.get("paced_reads", 0))
        if self.last is None or now - self.last > 90:
            self.__init__()
        self.last = now
        if self.start is None or self.start[1] != workers:
            # Don't attribute a change in Raiju count to a slot probe.
            self.start = stamp
            self.baseline = self.previous = None
            self.latency = None
            self.busy = False
        self.busy |= occupied >= self.limit * self.BUSY_RATIO
        elapsed = now - self.start[0]
        if elapsed < self.WINDOW_SECONDS:
            return
        self.rate = round((stamp[2] - self.start[2]) * 8 / elapsed / 1e6, 2)
        target = min(self.MAXIMUM, max(self.MINIMUM, self.PER_WORKER * workers))
        volume = stamp[2] - self.start[2]
        latency = (stamp[4] - self.start[4]) / volume if volume > 0 else None
        slower = self.latency and latency and latency > self.LATENCY_RATIO * self.latency
        self.latency = latency
        if pressure or stamp[3] > self.start[3] or slower:
            self.limit = max(self.MINIMUM, self.limit - 8)
            self.reason = "pressure" if pressure else "retry" if stamp[3] > self.start[3] else "latency"
            self.cooldown = now + self.COOLDOWN_SECONDS
        elif stamp[5] > self.start[5]:
            self.limit = self.previous or self.limit
            self.reason = "paced"
        elif self.baseline is not None and self.rate < self.baseline * self.MIN_GAIN:
            self.limit = self.previous
            self.reason = "probe_reverted"
            self.cooldown = now + self.COOLDOWN_SECONDS
        elif self.limit > target:
            self.limit = max(target, self.limit - 4)
            self.reason = "low_demand"
        elif self.rate > 0 and self.busy and self.limit < target and now >= self.cooldown:
            self.previous, self.baseline = self.limit, self.rate
            self.limit = min(target, self.limit + 4)
            self.reason = "probe"
            self.start, self.busy = stamp, False
            return
        else:
            self.reason = "hold"
        self.baseline = self.previous = None
        self.start, self.busy = stamp, False
