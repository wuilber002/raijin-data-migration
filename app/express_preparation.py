"""One-file discovery scope. Never grants transfer admission."""
from dataclasses import asdict, dataclass
from datetime import datetime
import hashlib
import json

from sqlalchemy import select

from app.raiju_multipart import DIRECT_SHA_LIMIT


class DestinationConflict(ValueError):
    """Local metadata cannot establish exclusive use of the OCI destination."""


MAX_ROUTE_PEERS = 256


def destination_route_conflict(session, source):
    """Check global active routes and durable identity-copy ownership once per batch."""
    from app.main import Source, destination_prefixes_overlap

    peers = select(Source.destination_prefix, Source.destination_identity_copy).where(
        Source.id != source.id, Source.destination_bucket == source.destination_bucket)
    if not source.destination_identity_copy:
        peers = peers.where(Source.archived_at.is_(None) | Source.destination_identity_copy.is_(True))
    # Use current column values, not cached peer entities. Never approve a truncated review.
    routes = session.execute(peers.limit(MAX_ROUTE_PEERS + 1)).all()
    return len(routes) > MAX_ROUTE_PEERS or any(
        source.destination_identity_copy or identity or destination_prefixes_overlap(source.destination_prefix, prefix)
        for prefix, identity in routes)


def source_etag(value):
    """Accept a bare opaque tag or a single pair of surrounding quotes."""
    if not isinstance(value, str):
        return None
    if value.startswith('"') and value.endswith('"'):
        value = value[1:-1]
    if (not value or len(value) > 128 or '"' in value
            or any(not 33 <= ord(char) <= 126 for char in value)):
        return None
    return value


def destination_conflict(source_id, key, destination):
    """Check immutable routes, including historical records, with exact index probes."""
    from app.main import ObjectRecord
    other = ObjectRecord.__table__.alias('other_object').c
    different = (other.source_id == source_id) & (other.object_key != key)
    routed = select(other.id).where(different, other.destination_object_key == destination).exists()
    if key == destination:
        return routed
    # object_destination_key falls back to the original key on legacy rows.
    legacy = select(other.id).where(different, other.object_key == destination,
        (other.destination_object_key == '') | other.destination_object_key.is_(None)).exists()
    return routed | legacy


def source_hold(session, source, *, own_job_id=None, prepared_wave=None):
    """The singleton rehearsal requires an otherwise idle, undrained source."""
    from app import main, wave_configurations
    from app.import_pipeline_pool import TERMINAL_WAVES

    if source.status == 'PAUSED':
        return 'SOURCE_PAUSED'
    if source.status in ('DISCOVERING', 'DISCOVERY_QUEUED'):
        return 'DISCOVERY_BUSY'
    if session.get(main.RuntimeSettings, 1) is None:
        return 'SETTINGS_UNAVAILABLE'
    if main.continuous_transfer_drain_requested(session, source.id):
        return 'TRANSFER_DRAIN'
    busy = main.DiscoveryJob.state.in_(('READY', 'RUNNING', 'PAUSED'))
    if own_job_id is not None:
        busy &= main.DiscoveryJob.id != own_job_id
    pipeline_busy = main.DynamicPipelineRun.status.not_in(wave_configurations.TERMINAL)
    wave_busy = main.Wave.status.not_in(TERMINAL_WAVES)
    if prepared_wave is not None:
        # Only after matching the exact singleton batch in a read-only inspection.
        pipeline_busy &= main.DynamicPipelineRun.id != prepared_wave.pipeline_run_id
        wave_busy &= main.Wave.id != prepared_wave.id
    for model, predicate, reason in (
        (main.DiscoveryJob, busy, 'DISCOVERY_BUSY'),
        (main.DynamicPipelineRun, pipeline_busy, 'PIPELINE_BUSY'),
        (main.Wave, wave_busy, 'WAVE_BUSY'),
    ):
        if session.scalar(select(model.id).where(model.source_id == source.id, predicate).limit(1)) is not None:
            return reason
    return None


def valid_inventory_key(key):
    return (isinstance(key, str) and bool(key.strip()) and len(key.encode()) <= 1024
            and not key.lower().startswith(('/', 's3://')) and not key.endswith('/')
            and not any(ord(char) < 32 for char in key))


def exact_key_boundary(key):
    """Keep existing folder grants stable; never use an empty bucket-wide boundary."""
    parent, separator, _ = key.rpartition('/')
    return parent + separator if separator else key


@dataclass(frozen=True, repr=False)
class FirstBatch:
    project_id: int
    source_id: int
    bucket: str
    region: str
    connection_id: int
    region_id: int
    endpoint: str
    destination: str
    route: str
    prefix: str
    key: str
    size: int
    etag: str
    modified: datetime
    selection: str = 'PREFIX'

    def __post_init__(self):
        if (any(type(i) is not int or i <= 0 for i in (
                self.project_id, self.source_id, self.connection_id, self.region_id, self.size))
                or not all((self.bucket, self.region, self.destination, self.endpoint, self.etag.strip()))
                or not isinstance(self.modified, datetime) or self.prefix.startswith('/')
                or not DIRECT_SHA_LIMIT < self.size <= 10 * 1024**4
                or self.selection not in ('PREFIX', 'EXACT_KEY')
                or (self.selection == 'PREFIX' and (
                    not self.prefix.endswith('/') or not self.key.startswith(self.prefix) or self.key == self.prefix))
                or (self.selection == 'EXACT_KEY' and (
                    not valid_inventory_key(self.key) or exact_key_boundary(self.key) != self.prefix))):
            raise ValueError('Invalid first-batch scope')

    @property
    def request_id(self):
        # A different browser token must not create another listing.
        data = dict(asdict(self), modified=self.modified.isoformat())
        if self.selection == 'PREFIX':
            del data['selection']  # Preserve prior prefix approvals and checkpoints.
        return hashlib.sha256(json.dumps(data, sort_keys=True).encode()).hexdigest()

    def matches_source(self, source):
        return (source.id == self.source_id and source.migration_project_id == self.project_id
                and source.s3_bucket == self.bucket and source.aws_region == self.region
                and source.aws_connection_id == self.connection_id
                and source.aws_connection_region_id == self.region_id
                and source.aws_endpoint_snapshot_json == self.endpoint
                and source.destination_bucket == self.destination and source.destination_prefix == self.route)

    def matches_configuration(self, source, params):
        return (self.matches_source(source) and params['approved_prefix'] == self.prefix
                and params.get('selection', 'PREFIX') == self.selection
                and params['pipeline_priority'] == 0 and params['max_bytes'] >= self.size
                and params['storage_class'] == 'STANDARD')

    def job_filter(self, job):
        from app.incremental_pipeline import batches
        return ((job.source_id == self.source_id) & (job.checkpoint_prefix == self.prefix)
                & select(batches.c.job_id).where(batches.c.job_id == job.id,
                    batches.c.request_id == self.request_id, batches.c.cursor.is_(None),
                    batches.c.state.in_(('LISTING', 'LISTED'))).exists())

    def verify_observation(self, rows):
        from app.main import utc_timestamp
        if (len(rows) != 1 or rows[0]['object_key'] != self.key or rows[0]['size_bytes'] != self.size
                or rows[0]['storage_class'] != 'STANDARD' or rows[0]['state'] != 'PENDING'
                or rows[0]['etag'] != self.etag
                or utc_timestamp(rows[0]['last_modified']) != utc_timestamp(self.modified)):
            raise ValueError('First-batch observation mismatch')

    def verify_materialization(self, session, job_id):
        from app.express_pilot_scope import inspect_batch, bound_pilot_reads
        session.flush()
        bound_pilot_reads(session)
        result = inspect_batch(session, job_id=job_id, project_id=self.project_id,
            source_id=self.source_id, prefix=self.prefix, destination=self.destination,
            route=self.route, max_objects=1, max_bytes=self.size, require_all_multipart=True,
            expected_candidate=self.request_id)
        if result.get('reason') == 'DESTINATION_CONFLICT':
            raise DestinationConflict()
        if not result['scope_matches'] or result['bytes'] != self.size:
            raise ValueError('First-batch materialization mismatch')
        return result['scope_fingerprint']
