# Transfer queue: isolated failures and executable handoffs

This correction is based on stable `main`, schema **19**. It contains no
persisted-read-models changes, migrations, new tables or concurrency increases.

## What changes

- Failed objects no longer make the console claim that every transfer is
  blocked. The actual next dispatch/idle/drain decision stays visible beside
  the failure notice. Completion is labelled `PARCIAL` when other objects can
  still be processed, or `PENDÊNCIAS` when only failures remain. Full-queue ETA
  stays unavailable until the failed work is resolved; no completion date is
  invented for quarantined objects.
- A competing source must have a `TRANSFER_CONTINUOUS` task in `READY`, with
  its availability time reached, before it can make a healthy source empty
  its workers. Backlog alone, a failed task or a future retry is not an
  executable handoff. A task may anchor another wave of that same source.
- When the competing dispatcher becomes executable, existing restored-first
  ordering, expiry, score and fairness still apply. In-flight objects/parts
  are not interrupted. Pause, drain, maintenance and lease rules are unchanged.
- If AWS/OCI setup fails before object I/O, the dispatcher immediately releases
  only its unstarted reservations and closes that failed batch. Those objects
  keep their READY/checkpoint evidence. A failed setup stores a five-minute
  source retry boundary on its existing task; governance respects it instead
  of immediately recreating another task. This survives restart without new
  schema or a source/global pause. Transient task retries keep their existing
  retry policy. Other sources do not lose copy slots during the setup hold.
- Future OCI transfer failures retain safe provider/status/operation/request-ID
  evidence under `last_transfer_error.oci` and in worker logs. AWS evidence
  keeps its existing `aws` field. Raw exception messages, headers, endpoints,
  PARs and object names are not added to this OCI evidence.

The OCI instance-principal SDK client already refreshes the signer and retries
a 401 once. A subsequent `NotAuthenticated` remains actionable; this patch
does not add unlimited retries, silently requeue existing failures or change
IAM/credential configuration. See the [SDK request implementation](https://github.com/oracle/oci-python-sdk/blob/master/src/oci/base_client.py)
and [Oracle's token refresh guidance](https://docs.oracle.com/en-us/iaas/tools/python/latest/raw-requests.html).

## Operator validation

Install through the safe-maintenance update workflow, validate health/revision,
then manually end maintenance while preserving prior pause/drain policies.
No production deployment is performed by these local checks.

With healthy ordinary work and only failed/future-retry competitors, there
should no longer be repeated `CONTINUOUS_TRANSFER_SOURCE_YIELD` events just
because their backlog exists. A newly runnable restored source must still
receive the next safe handoff. Inspect object confirmations, not only a
momentary `0` active workers or Mbps for very small files.

For the investigated Varstation netskope source (ID 29), this read-only query
counts delivery evidence for segments started during the last 15 minutes:

```sh
sudo podman exec raijin-postgres psql -U migration -d migration -c "
SELECT now() AS sampled_at, count(*) AS delivered_objects,
       COALESCE(sum(bytes_transferred), 0) AS delivered_bytes,
       max(completed_at) AS last_confirmation
FROM transfer_lane_segments
WHERE source_id = 29
  AND started_at >= now() - interval '15 minutes'
  AND exit_reason = 'OCI delivery accepted with cryptographic evidence';"
```

Other installations must substitute the source ID. The query excludes work
started before that window, even if it completed within it.

Actual invalid AWS credentials, IAM permissions or OCI authentication remain
operator configuration issues. Correct them before explicitly retrying failed
work. Do not resubmit an AWS restore as an authentication-recovery shortcut:
it is separate from transfer and may incur charges.

## Local checks

`tests/test_transfer_auth_isolation.py` covers failed/absent/paused/cancelled/
future tasks, a real READY transition, source-wide task anchors, AWS/OCI setup
failure/reservation cleanup/durable cooldown, safe OCI evidence and terminal
401 classification. `tests/test_restored_transfer_priority.py`
continues exercising the real dispatch loop, restored precedence/fairness and
PostgreSQL read-only/indexed probes. All cloud operations are simulated.

`tests/test_transfer_lane_diagnostics_ui.py` renders the actual decorator in
Chromium for mixed failures, failed-only queues, drain, retry, active copies,
zero-byte work and healthy work,
including desktop/mobile captures. It aborts external requests and does not
need an API or a production browser session.

Verified local runs (overlapping runs are not summed as unique tests):

- Worker/auth/restore-priority/multipart/redaction: **125 passed, 3 skipped**,
  SQLite and isolated PostgreSQL. The SQLite skips require PostgreSQL query
  plans or READ ONLY enforcement and run on PostgreSQL.
- Final reservation ownership filter: **4 passed**, AWS/OCI setup failures
  on both databases; no active/foreign work or multipart evidence discarded.
- Operational contract/restore UI/history/maintenance: **348 passed,
  6 skipped**, SQLite; PostgreSQL counts/maintenance/OCI supplement:
  **38 passed, 2 skipped** (overlaps the other suites).
- Chromium UI: **7 passed**, including desktop/mobile visual inspection.

JUnit artifacts for this execution are `/tmp/raijin-transfer-auth-isolation-final.xml`,
`/tmp/raijin-transfer-setup-ownership-final.xml`,
`/tmp/raijin-transfer-auth-operational-final.xml`,
`/tmp/raijin-transfer-auth-safety-regression.xml` and
`/tmp/raijin-transfer-lane-diagnostics-ui-final.xml`. These local results do not
claim deployment or validation of real provider credentials.
