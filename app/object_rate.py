"""Short-lived, one-slot experiments for a homogeneous direct-copy lane."""
from statistics import median


class ObjectRate:
    MAX_BYTES = 1024 ** 2
    WINDOW = 20
    SAMPLES = 3
    COOLDOWN = 60

    def __init__(self):
        self.reset()

    def reset(self):
        self.started = None
        self.count = self.peak = 0
        self.samples = []
        self.baseline = None
        self.approved = self.target = None
        self.next_probe = 0
        self.last_rate = None

    def submitted(self, size, active):
        if size is None or not 0 <= size <= self.MAX_BYTES:
            self.reset()
        else:
            self.peak = max(self.peak, active)

    def completed(self, size):
        if size is None or not 0 <= size <= self.MAX_BYTES:
            self.reset()
        elif self.started is not None:
            self.count += 1

    def decide(self, now, base, ceiling, eligible):
        """Return a temporary target or None for the normal Mbps policy.

        Peak admission includes workers that finish between controller polls.
        Never mix a baseline with a partly filled trial or another workload.
        """
        if not eligible or ceiling < base:
            self.reset()
            return None, None
        if self.started is None:
            self.started = now
            self.target = self.approved = base
            return None, None
        if self.target > ceiling:
            self.reset()
            return None, None
        elapsed = now - self.started
        if elapsed < self.WINDOW:
            return (self.target if self.samples or self.baseline or self.last_rate else None), None
        count, peak = self.count, self.peak
        self.started, self.count, self.peak = now, 0, 0
        if elapsed > 2 * self.WINDOW or count < 2 * self.target or peak < self.target:
            self.reset()
            return None, None
        self.last_rate = count * 60 / elapsed
        if now < self.next_probe:
            return self.target, None
        self.samples.append(self.last_rate)
        if len(self.samples) < self.SAMPLES:
            return self.target, None
        rate = median(self.samples)
        noise = median(abs(x - rate) for x in self.samples)
        self.samples.clear()
        if self.baseline:
            previous, jitter = self.baseline
            self.baseline = None
            if rate - previous > max(previous * .05, 2 * max(noise, jitter)):
                self.approved = self.target
                outcome = 'approved'
            else:
                self.target = self.approved
                outcome = 'reverted'
            self.next_probe = now + self.COOLDOWN
            return self.target, f'object-rate probe {outcome}: {previous:.1f} -> {rate:.1f} objects/min'
        if self.target < ceiling and noise <= rate * .15:
            self.baseline = rate, noise
            self.target += 1
            return self.target, f'object-rate probe at {self.target} workers: {rate:.1f} objects/min'
        return self.target, None
