"""Mode routing shared by the dedicated Kō and compatibility workers."""

from app import express_discovery

INELIGIBLE = "Source is no longer eligible for remote discovery"


def run_scoped(session, settings, source, job):
    """Scoped jobs own their eligibility checks, not the full scan state."""
    if job.mode == express_discovery.MODE:
        express_discovery.process(session, settings, job)
    elif job.mode == 'INCREMENTAL_PREFIX':
        from app import incremental_pipeline
        incremental_pipeline.run(session, source, settings, job)
    elif job.mode == 'IMPORT_MISSING_KEYS':
        from app import import_discovery
        import_discovery.run(session, source, settings, job)
    else:
        return False
    return True


def run_inventory(session, source, settings, job, *, listing, manifest, tiering):
    handler = {'REMOTE_LIST': listing, 'S3_INVENTORY_MANIFEST': manifest,
               'INTELLIGENT_TIERING_ARCHIVE_PROBE': tiering}.get(job.mode)
    if handler is None:
        raise RuntimeError(f"Unsupported discovery job mode {job.mode}")
    handler(session, source, settings, job)
