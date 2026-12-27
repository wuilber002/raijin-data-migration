"""Inventory-only scope for continuous P0 file imports; no cloud requests."""
from fastapi import HTTPException

from app.managed_import_preview import _JsonArrayDigest


class Preview:
    """Bind the ordered revision list and its route, not just the uploaded text."""

    def __init__(self, source, payload):
        from app import main as m
        self.source = source
        self.prefixes = tuple(m.source_prefix_values(source))
        self.digest = _JsonArrayDigest()
        self.digest.add(['p0-import-v1', source.id, source.migration_project_id,
                         source.aws_connection_id, source.aws_connection_region_id,
                         source.aws_region, source.aws_bucket_region, source.s3_bucket,
                         self.prefixes, source.destination_bucket, source.destination_prefix,
                         source.destination_identity_copy, payload.max_bytes, payload.restore_days,
                         payload.restore_tier, payload.transfer_release_policy, payload.storage_class])
        self.restore_bytes = self.restore_count = 0
        self.examples = []

    def add(self, obj):
        from app import main as m
        destination = m.object_destination_key(obj)
        if (not obj.object_key.startswith(self.prefixes) or obj.object_key.startswith('/')
                or destination != m.resolve_destination_object_key(self.source, obj.object_key)):
            raise HTTPException(409, 'P0_ROUTE_CHANGED')
        self.digest.add([obj.id, obj.object_key, obj.version_id, obj.etag, obj.size_bytes,
                         obj.storage_class, obj.archive_status, destination])
        if m.object_requires_restore(obj):
            self.restore_count += 1
            self.restore_bytes += obj.size_bytes
        if len(self.examples) < 10:
            self.examples.append(dict(key=obj.object_key, version=obj.version_id,
                                      destination=destination, storage_class=obj.storage_class))

    def result(self, response):
        complete = response['objects'] and not any(
            response[key] for key in ('missing', 'unavailable', 'filtered_out'))
        return dict(scope=self.digest.finish() if complete else None,
                    destination_bucket=self.source.destination_bucket,
                    destination_prefix=self.source.destination_prefix,
                    restore_objects=self.restore_count, restore_bytes=self.restore_bytes,
                    examples=self.examples)
