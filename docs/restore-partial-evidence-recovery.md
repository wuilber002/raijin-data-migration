# Restore recovery when a Batch receipt is missing

Resume restore monitoring on the existing attempt. An independent, version-scoped
S3 metadata check records availability, active restore, archival without an
observed active restore, or an inconclusive result. It does not edit the Batch
receipt. Reports read at most 20 persisted observations and never call S3.

After the first recovery read, incomplete Batch reports are checked at most
once every six hours. When the original manifest has an ETag, a not-modified
response skips its CSV files. Availability polling still runs for pending
objects and backs off when no files are ready.

For an Intelligent-Tiering file with a pending Batch receipt and an archived
observation, an operator can approve one individual restore. The worker checks
the current route, exact object identity, and S3 status immediately before
sending. It does not send if restore is active or if identity cannot be
confirmed. The direct request requires `s3:RestoreObject` scoped to the file
on the source's migration role. No permission or AWS setting is changed by the
Raijin update. Version IDs are passed when available; for unversioned objects,
the final HEAD verifies ETag and size, but S3 does not support a conditional
RestoreObject against that ETag.

The approval is consumed durably before submission. A lost response is kept
as uncertain and is not automatically resent. A later availability check may
establish readability without rewriting the historical Batch outcome.
