# Restored transfer refill and release accounting

This hotfix is based on the stable `main` schema 19. It does not include the
persisted-console-read-models development, new tables, UI changes or a schema
migration. It does not change throughput limits or increase worker capacity.

## Worker refill

Previously any eligible competing source stopped replenishment after the
initial cohort. A restored source could therefore drain its workers and create
another dispatcher that selected that same restored source again.

While restored objects remain eligible in the current source, ordinary backlog
alone no longer forces that drain. A read-only probe reuses the global selector's
restore class, expiry, score and durable project/source fairness ordering. Only
another restored winner makes the current source yield. Earlier-expiring work
and fair turns between equally urgent restored sources still cause a handoff.
Ordinary-source cohort fairness remains unchanged.

The probe records neither a lane decision nor an event and does not advance
fairness. Its restored-only selection skips the ordinary candidate fetch/sort;
it does not sort a large ordinary queue merely to confirm that restored work
has precedence. Existing pause, drain, retry and archive predicates still apply.

A handoff never interrupts admitted objects or multipart work. Workers finish
at the existing safe boundary. Maintenance and shutdown checkpoints continue
to take precedence. A final handoff when no restored READY work remains is valid.

## Release accounting

PostgreSQL admission now uses `INSERT ... ON CONFLICT DO NOTHING RETURNING id`.
The release count increases only for an identity actually inserted by that
transaction. An indeterminate driver `rowcount = -1` cannot produce a negative
count, and a concurrent loser counts zero. Reactivating a cancelled queue
identity still counts once; repeated admission remains idempotent and paged.

Existing historical negative event messages are not rewritten. This correction
affects new release events; it does not recopy already delivered objects, reset
the queue, cancel restores or change completion evidence.

## Operational validation

Install through the existing safe-maintenance update process and manually end
maintenance after health validation. While restored READY work exists and no
more urgent restored source wins, free worker slots should be replenished
without repeated SOURCE_YIELD/recreation merely because ordinary backlog exists.
Autoscaling still controls the actual concurrency; five leases alone do not
establish a fixed five-worker ceiling.

Validate rates over a sustained interval, completed bytes and error events,
not a single instantaneous Mbps sample. New restore releases should report
nonnegative inserted counts; duplicate/concurrent admission must not inflate them.
No production VM or real AWS/OCI operation was used to implement the hotfix.

## Automated checks

Final local regression: 465 distinct tests passed and six backend-specific
variants skipped. PostgreSQL concurrency, READ ONLY, no-expiry restores and
execution-plan checks passed. Schema and release manifest remain at revision 19.

The regression exercises the real dispatcher loop with deterministic futures:
restored work keeps replenishing despite ordinary competition, while an earlier
restore or an equal-urgency fair turn still receives the lane. It also covers
restores without an expiry, READ ONLY arbitration, bounded PostgreSQL plans
with ten thousand ordinary items, indeterminate driver row counts, concurrent
admission, cancelled-identity reuse and the existing thousand-object page limit.

Run the focused tests with an isolated local PostgreSQL database configured
through `RAIJIN_TEST_POSTGRES_URL`; without it the PostgreSQL variants skip:

```sh
python3 -m pytest -q tests/test_restored_transfer_priority.py tests/test_restored_transfer_counts.py
python3 -m pytest -q tests/test_operational_contract.py tests/test_maintenance.py
python3 -m pytest -q tests/test_throughput_limit.py tests/test_production_migrations.py
```
