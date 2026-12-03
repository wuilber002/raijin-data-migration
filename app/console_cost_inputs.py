"""Financial input identities, not another estimator or settings serializer.

Only whitelisted scalar public/financial fields enter the digest. The durable
ledger stores hashes/ownership, never a settings/PAR row, credentials, provider
payloads or user-controlled arbitrary metadata. Unknown legacy fields cannot
be mistaken for a complete version of an input.
"""

from datetime import datetime, timezone
import hashlib
import json
import math

VERSION = 1
KINDS = ('cost_pricing', 'global_aws_pricing')

# These are exactly the unit rates consumed by the existing estimator. Kept
# independent of app.main import-time initialization; a contract test compares
# the list to the authoritative public pricing model.
RATES = (
    'aws_batch_job_usd', 'aws_batch_object_usd_per_1000', 'aws_s3_put_list_usd_per_1000',
    'aws_s3_get_usd_per_1000', 'aws_glacier_bulk_retrieval_usd_per_gib',
    'aws_glacier_standard_retrieval_usd_per_gib', 'aws_deep_archive_bulk_retrieval_usd_per_gib',
    'aws_deep_archive_standard_retrieval_usd_per_gib', 'aws_transfer_out_usd_per_gib',
    'aws_restore_temp_standard_usd_per_gib_month', 'oci_put_usd_per_10000',
    'oci_get_usd_per_10000', 'oci_storage_usd_per_gib_month',
)
FIELDS = {
    'sources': ('name', 'aws_connection_id', 'aws_region'),
    'waves': ('source_id', 'restore_tier', 'restore_days'),
    'aws_connections': ('label',),
    'runtime_settings': ('cost_estimation_enabled', 'multipart_part_size_mib',
        'preserve_s3_tags', 'cost_include_aws_transfer_out'),
    'cost_pricing': ('aws_connection_id', 'currency', 'reference', 'expected_restore_poll_cycles',
        'include_aws_transfer_out', 'include_oci_costs', *RATES, 'updated_at'),
    'global_aws_pricing': ('aws_region', 'currency', 'rates_json', 'source_url', 'fetched_at', 'error'),
}
BOOLEANS = frozenset(('cost_estimation_enabled', 'preserve_s3_tags', 'cost_include_aws_transfer_out',
    'include_aws_transfer_out', 'include_oci_costs'))
DATES = frozenset(('updated_at', 'fetched_at'))


def digest(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(',', ':'), allow_nan=False).encode()).hexdigest()


def values(kind, instance):
    """Explicit ORM-to-input adapter; never vars(instance)/model serialization."""
    if kind not in FIELDS:
        raise ValueError('Unsupported financial input kind')
    return {field: getattr(instance, field) for field in FIELDS[kind] if hasattr(instance, field)}


def signature(kind, row):
    if kind not in FIELDS:
        raise ValueError('Unsupported financial input kind')
    if not row or row.get('cost_input_truncated') or not set(FIELDS[kind]) <= row.keys():
        return None
    try:
        normalized = {}
        for field in FIELDS[kind]:
            item = row[field]
            if isinstance(item, str) and len(item) > 65536:
                return None
            if field in BOOLEANS:
                if type(item) not in (bool, int) or item not in (0, 1):
                    return None
                item = bool(item)
            elif field in DATES and item is not None:
                if isinstance(item, str):
                    item = datetime.fromisoformat(item.replace('Z', '+00:00'))
                item = item.replace(tzinfo=item.tzinfo or timezone.utc).astimezone(timezone.utc).isoformat()
            elif field == 'rates_json':
                # A public mapped price cache normally has thirteen entries.
                # Corrupt/unexpected provider data must not consume unbounded
                # consolidation work or be retained as a projection payload.
                if not isinstance(item, str) or len(item) > 65536:
                    return None
                parsed = json.loads(item)
                if not isinstance(parsed, dict) or not set(parsed) <= set(RATES):
                    return None
                if any(type(rate) not in (int, float) or not math.isfinite(rate) or rate < 0 for rate in parsed.values()):
                    return None
                item = parsed
            elif field in RATES and item is not None:
                if type(item) not in (int, float) or not math.isfinite(item) or item < 0:
                    return None
                item = float(item)
            normalized[field] = item
        return digest(dict(version=VERSION, kind=kind, inputs=normalized))
    except (ValueError, TypeError, AttributeError, OverflowError, RecursionError):
        return None


def encode(kind, row):
    if kind not in FIELDS:
        return {}
    result = dict(cost_input_version=VERSION, cost_input_signature=signature(kind, row))
    if kind == 'cost_pricing':
        result['cost_connection_id'] = row.get('aws_connection_id')
    elif kind == 'global_aws_pricing':
        result['cost_region'] = row.get('aws_region')
    return result


def publication_versions(source, wave, settings, pricing, public, *, connection=None):
    public_row = {field: public.get(field) for field in FIELDS['global_aws_pricing'] if field != 'rates_json'}
    public_row['rates_json'] = json.dumps(public['rates'], sort_keys=True, allow_nan=False)
    result = dict(version=VERSION,
        source=signature('sources', values('sources', source)),
        wave=signature('waves', values('waves', wave)),
        settings=signature('runtime_settings', values('runtime_settings', settings)),
        connection=signature('aws_connections', values('aws_connections', connection)) if connection is not None else None,
        connection_pricing=signature('cost_pricing', values('cost_pricing', pricing)) if pricing is not None else None,
        public_pricing=signature('global_aws_pricing', public_row))
    required = ('source', 'wave', 'settings', 'public_pricing')+ (('connection_pricing',) if pricing is not None else ())
    if source.aws_connection_id is not None:
        required += ('connection',)
    if any(result[field] is None for field in required):
        raise ValueError('Financial inputs are incomplete or invalid')
    return dict(result, input_version=digest(result))


def prepare_upgrade(connection):
    """Request a bounded ledger replay of financial metadata, not objects."""
    from sqlalchemy import update
    from app import console_read_models as rm
    rm.generation_context.require_active()
    current = rm.state(connection)
    connection.execute(update(rm.facts.checkpoint).where(
        rm.facts.checkpoint.c.tenant_id == current['tenant_id'],
        rm.facts.checkpoint.c.entity_type.in_(list(FIELDS)))
        .values(cursor_id=0, done=False))


def require_applied(connection, current, source, wave, pricing, versions):
    """Constant-size proof: financial metadata, not a quiet object pipeline.

    An active transfer inbox is allowed. New metadata read under READ COMMITTED
    must not be published with an older applied identity; missing versions need
    the bounded metadata replay, never a raw-object fallback.
    """
    from sqlalchemy import select, text, tuple_
    from app import console_read_models as rm
    def refuse():
        raise rm.ProjectionUnavailable('Insumos financeiros aguardando captura/consolidação.')
    if not current['capture_enabled'] or not current['baseline_complete'] or current['state'] != 'SHADOW':
        refuse()
    kinds = list(FIELDS)
    for table, done in ((rm.bootstrap, 'enumerated'), (rm.facts.checkpoint, 'done')):
        rows = dict(connection.execute(select(table.c.entity_type, table.c[done]).where(
            table.c.tenant_id == current['tenant_id'], table.c.entity_type.in_(kinds)).limit(len(kinds)+1)).all())
        if set(rows) != set(kinds) or not all(rows.values()):
            refuse()
    if metadata_pending(connection, current):
        refuse()
    expected = {('sources', source.id): versions['source'], ('waves', wave.id): versions['wave'],
        ('runtime_settings', 1): versions['settings']}
    if source.aws_connection_id is not None:
        expected[('aws_connections', source.aws_connection_id)] = versions['connection']
    if pricing is not None and pricing.id is not None:
        expected[('cost_pricing', pricing.id)] = versions['connection_pricing']
    public_id = connection.scalar(text('SELECT id FROM global_aws_pricing WHERE aws_region=:region'), {'region': source.aws_region})
    if public_id is not None:
        expected[('global_aws_pricing', public_id)] = versions['public_pricing']
    try:
        rows = {(kind, identity): json.loads(raw) for kind, identity, raw in connection.execute(select(
            rm.ledger.c.entity_type, rm.ledger.c.entity_id, rm.ledger.c.payload_json).where(
            rm.ledger.c.tenant_id == current['tenant_id'],
            tuple_(rm.ledger.c.entity_type, rm.ledger.c.entity_id).in_(list(expected))))}
    except (ValueError, TypeError, RecursionError):
        refuse()
    if any(key not in rows or not isinstance(rows[key], dict) or rows[key].get('cost_input_version') != VERSION or
            rows[key].get('cost_input_signature') != signature for key, signature in expected.items()):
        refuse()


def metadata_pending(connection, current):
    """Indexed financial invalidations only; safe in a snapshot HTTP envelope."""
    from sqlalchemy import select
    from app import console_read_models as rm
    return any(connection.execute(select(rm.changes.c.entity_id).where(rm.changes.c.tenant_id == owner,
        rm.changes.c.entity_type.in_(list(FIELDS))).limit(1)).first() is not None
        for owner in rm.capture_namespace.input_tenants(current))
