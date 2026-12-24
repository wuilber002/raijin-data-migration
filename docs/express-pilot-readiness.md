# Express P0 pilot readiness

**Decision: NO-GO for live activation.** Keep `PILOT_ENABLED = False`.
OCI evidence verifies an acknowledged commit whose receipt the test discarded;
it does not resolve an operation still in flight. The Raiju multipart gate
works in isolation, but the live dispatcher does not pass it to
`transfer_object`. A global flag flip alone would not enforce the tested
multipart behavior.

## Next engineering delivery — dispatcher contract in isolation

1. Pass the exact queue item and lease token from the live P0 dispatch path to
   the durable window adapter. Scope it to eligible STANDARD multipart
   objects. Cover both anchor and borrowed slots, and never route ordinary
   jobs through the Express gate.
2. Recheck the current restore budget, outstanding claims and pause/drain
   state before each batch and before commit. Park at a durable checkpoint
   when work no longer fits; do not consume an ordinary retry for a safe
   pause. Keep ambiguous reservations fenced; do not substitute the ungated
   path when the gate refuses.
3. Exercise the real scheduler and dispatcher against a disposable PostgreSQL
   database with mocked providers: lease contention, budget expiring after
   claim, restore pressure during upload, worker restart, wrong scope,
   ambiguous commit and exactly-once assisted settlement. Confirm no new
   claim after a hold, and no regression in ordinary FIFO, retry preference
   or restore urgency. Keep the live pilot disabled.

## Approval gates for one real batch

| Gate | Required evidence |
| --- | --- |
| Exact scope | Approve one project/source, one S3 prefix, the OCI route, a fixed object list or one bounded discovery batch, and a maximum byte/object budget. Candidate source is `grar-migracao-final-genesis`; the real prefix and route are not assumed. Only STANDARD; no archive restore, remapping or shadow-to-live promotion of other sources. |
| Artifact | All affected workers run the same approved revision. Explicitly identify how new Express work is stopped and keep a disabled artifact compatible with the installed schema. Do not activate archived cases or the ordinary-transfer improvement plan. |
| Capacity | A recent observer capture on that exact revision/VM under representative load, with fresh samples and a real `WOULD_FIT` result for the chosen first batch after charging current leases and restore demand. An old or partial estimate is not admission evidence. Use the Express-only review; UI-ASYNC remains a separate pending acceptance. |
| Isolation and baseline | No unresolved Express hold. Record normal-lane throughput, restore risk and the current backlog before starting. Start with one Express object at a time and require operator presence. Do not give the entire expected 400 TB an open-ended approval. |
| Reversal and authorization | Rehearse blocking new work, draining and rolling back on the same schema in isolation. A separate operator approval is required for the live batch and its stop conditions. |

## Stop and reverse

- Stop new Express discovery and admissions if measurements expire, the
  controller cannot prove available capacity, protected restores move into
  risk, the route changes or an OCI outcome becomes uncertain. Respect any
  operator pause or drain. Do not interrupt ordinary copies.
- Let known in-flight work reach a safe boundary. Keep uncertain reservations
  and/or checkpoints. A missing object, lease timeout or idle worker alone
  is not proof that a prior request cannot still change remote state.
- Revert to a prevalidated P0-disabled artifact through controlled maintenance
  with the same schema. Do not downgrade the database, release reservations
  by SQL, delete staged backlog or reclassify work. Compare bounded captures
  with the [reversal procedure](express-continuous-pipeline-plan.md#evidências-do-ensaio-de-reversão).
  Verify ordinary transfers resume and the identified P0 backlog remains
  fenced before considering a new approval.

No new OCI test or change on the production VM is required to start the
isolated engineering delivery.
