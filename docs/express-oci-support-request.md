# OCI support request: terminal state of an interrupted UploadPart

**Question for Oracle Support:** Can OCI independently confirm that an
`UploadPart` request with a lost response has finished and can no longer
modify an existing multipart upload?

Please confirm:

1. Can Support resolve the exact request from its caller-supplied
   `opc-client-request-id` when the caller did not receive
   `opc-request-id`? If so, what metadata and UTC time range are required?
2. Can OCI distinguish a request that was never received from one that is
   still queued, processing, or already terminal? What evidence is available
   for each case, and does it cover delayed writes after an error?
3. Is there a documented API or contract that establishes this fence for
   **every outstanding request** for one upload ID without discarding already
   accepted parts? If only abort is supported, is its success response a
   documented terminal fence, and what ordering guarantees apply to an
   already issued request? The workflow does not allow aborting a production
   upload without a separate decision to discard the checkpoint.
4. Are the guarantees the same for a client timeout versus a connection
   drop, and what changes if a commit was already issued?

For a specific **authorized synthetic** case, provide the region, bucket,
upload ID, UTC interval, part numbers and request IDs through the restricted
support channel. Do not include credentials, PAR URLs, lease tokens, or
customer object keys. Raijin can prove whether its original worker was
stopped separately; this request concerns the provider-side state only.

Until there is a contract with positive terminal evidence, the Express pilot
remains disabled and ambiguous part reservations remain held.
