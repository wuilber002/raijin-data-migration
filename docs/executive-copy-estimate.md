# Executive copy-time estimate

The executive summary shows copy time remaining and copy time for the whole
confirmed inventory. Neither value is a finish date: restore, queue wait,
and a project's share of the transfer lane are not included.

Inventory generations maintain object counts and bytes in four size bands
(up to 1 MiB, 16 MiB, 256 MiB, and above). Confirmed delivery, including objects
validated as already present in the destination, is subtracted within each
band. After upgrading, Raikō::Kei fills existing profiles from the frozen
inventory, in resumable pages of at most 1,000 members. A new generation
builds its profile during normal publication. No new discovery is required
for an existing complete inventory.

Reference measurements are bounded to recent completed copies and active
Raiju observations from the last 14 days. Small-object work uses observed
median seconds per file; large-object work uses median bytes per second.
The model accounts for observed concurrency and the shared lane's
conservative bandwidth. It uses the larger of the bandwidth floor and
estimated worker time within a band, not the sum of both. Bands without
enough samples use a fallback and are labeled preliminary.

The admitted producer persists each source's estimates and their project
sum. The summary reads one point for the requested project and checks it
against the already-read inventory generations. It never enumerates files,
queries providers or calculates a new estimate in an HTTP request. Missing
sources are not counted as zero; confirmed empty sources are. During rollout,
projects with large existing inventories may show partial or unavailable
estimates until the background cursor reaches them.
