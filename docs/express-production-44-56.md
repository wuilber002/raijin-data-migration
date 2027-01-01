# Express production task — baseline afd0e6a4

- [x] 44–48: split checkpoint costs, continuous samples, monotone capture, empty files, slot retention.
- [x] 49–52: operational publication on the consolidator, event refresh, independent history health, admission metrics.
- [x] 53–56: shared accounting, adaptive file concurrency, fair multipart service, simulation.

The live lease ledger is read under the existing lane barrier at claim.
Allow a second file only in the same wave with the peer batch accounted,
at least four workers, two healthy observations, 200 free Mbps and either
an hour of slack or no deadlines. Keep one durable multipart grant; local
FIFO alternates batches, not bytes. This does not promise equal Mbps.

Local validation: SQLite and simulated turns (10,000 per scenario with
5/6/8/16 callers). Pending: PostgreSQL integration and live verification of
two-file throughput, recovery, zero-byte receipts and expiry margins.

Rollout: no live cloud writes during validation. Keep the global expiry veto,
immutable grants and durable recovery evidence. Verify progress and expiry
headroom on a post-update bundle before increasing the concurrency ceiling.
