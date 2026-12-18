"""Bounded OCI multipart upload with best-effort cleanup of its own parts."""
import os

PART_BYTES = 128 * 1024 * 1024


class UploadManager:
    def __init__(self, client, *, allow_multipart_uploads=True, allow_parallel_uploads=False,
                 parallel_process_count=1, sdk=None, part_bytes=PART_BYTES):
        if (not allow_multipart_uploads or type(allow_parallel_uploads) is not bool
                or type(parallel_process_count) is not int or not 1 <= parallel_process_count <= 16
                or type(part_bytes) is not int or part_bytes < 1024 * 1024):
            raise ValueError('unsupported backup upload policy')
        if sdk is None:
            import oci.object_storage as sdk
        self.client = client
        self.sdk = sdk
        self.part_bytes = part_bytes
        self.parallel_process_count = parallel_process_count if allow_parallel_uploads else 1

    def upload_file(self, namespace, bucket, name, path, **kwargs):
        if os.stat(path).st_size <= self.part_bytes:
            manager = self.sdk.UploadManager(self.client, allow_multipart_uploads=True,
                                             allow_parallel_uploads=False)
            return manager.upload_file(namespace, bucket, name, path, **kwargs)
        assembler = self.sdk.MultipartObjectAssembler(
            self.client, namespace, bucket, name, part_size=self.part_bytes,
            allow_parallel_uploads=self.parallel_process_count > 1,
            parallel_process_count=self.parallel_process_count, **kwargs)
        # Only abort an upload whose ID has actually been received. A lost
        # response to new_upload is ambiguous; bucket lifecycle must clean it.
        assembler.new_upload()
        try:
            assembler.add_parts_from_file(path)
            assembler.upload()
            return assembler.commit()
        except Exception:
            try:
                assembler.abort()
            except Exception:
                # Keep the original failure; no committed object or local
                # source is ever removed by this cleanup attempt.
                pass
            raise
