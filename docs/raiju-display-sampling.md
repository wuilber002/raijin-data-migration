# Raiju display throughput (schema 175)

The dedicated Raiju process owns one in-memory, monotonic 15-second window.
Every five seconds it publishes one display frame while busy or draining the
window. The first frame requires a full window after process start. A resumed
multipart upload contributes only newly checkpointed bytes. A direct PUT
contributes at durable delivery. This measures accepted payload, not NIC usage.

The aggregate includes recently finished files; active cards show only the
matching object and attempt. Never assign a previous file's bytes to a reused
slot. Independently rounded Mbps values can differ by a few hundredths.
After 15 seconds without a fresh frame the UI treats the rate as unknown.

The visible Queue with auto-refresh enabled reads one indexed frame every
five seconds, independently of the heavier user-selected refresh interval.
It never polls individual files. The history reads six hours, retaining older
control points only before the first display frame. Seven hours are retained
by the writer. The independent control measurements remain the inputs for
capacity, forecasting and scaling: overlapping windows are not independent.

After rollout check the last point and timestamp against the Queue popup,
including after a worker restart. In a stable cohort compare the total against
the active cards after 15 seconds without file switches. During rotation,
verify a finished copy ages out without appearing in the replacement card.
No cloud request or manual backfill is needed for the migration.

Diagnostic bundles include `raiju-display-samples.json`, newest first, limited
to 1,000 frames (about 83 minutes at a five-second cadence). Check coverage,
intervals and age before comparing rates. Attempt numbers are local aliases,
not Raiju slot numbers. A positive difference can include completed attempts
within the window; it is an estimate, not proof of additional network traffic.
An active sum above the total beyond rounding tolerance is flagged separately.
Invalid frames carry no rates. Never sum overlapping frames to infer bytes.
