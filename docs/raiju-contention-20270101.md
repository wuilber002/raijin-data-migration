# Raiju contention — internal task

Baseline b954da46. Evidence: 07:14 UTC, wave 154, not proof of row ownership.

- [x] Close controller transactions before external setup, waits and executor shutdown.
- [x] Bound controller contention retries without extending authorization.
- [x] Separate busy peer windows from unresolved writes.
- [x] Settle Express results synchronously with lease fencing.
- [x] Reconcile projected occupancy with durable state, failing closed on uncertainty.
- [x] Add sanitized lock-holder evidence and tests.

Bundle: compare raiju_lock_candidates to raiju_controller_xid_matches by PID,
backend start and transaction start. Absence of an XID match is inconclusive.
PostgreSQL integration and deployed throughput remain rollout checks.

Acceptance: preserve multipart receipts, recheck risk on every admission, never
steal an active token. Compare the next bundle's controller clock, leases,
settlements and verified OCI receipts. No live cloud operations in tests.
