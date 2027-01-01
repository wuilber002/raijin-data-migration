# P0 admission continuity — internal task

Branch: fix/express-capacity-unavailable-classification. Baseline: d7b6a4a3.

- [x] Classify publication failures without changing the retry protocol (bc001cb8).
- [x] Isolate provably unrelated capture backlog; retain global risk veto (b580a9cd).
- [x] Signal bounded refresh through the existing asynchronous panel queue (86815ab4).
- [x] Export correlated slot decisions, samples and blockers in diagnostics.

The bundle includes express-admission-timeline.json (last 2,000 slot events,
oldest first, with a truncation flag). A refresh flag indicates a request,
not a successful publication. Compare version and sample_at on later offers.
Local targeted checks passed; PostgreSQL integration and live recovery remain
to be verified after deployment.

Acceptance: synthetic failures and regressions locally, then check the next
operator bundle for the resumed item, publication age and actual slot outcome.
Never reuse a superseded observation, waive a restore or force a reservation.
