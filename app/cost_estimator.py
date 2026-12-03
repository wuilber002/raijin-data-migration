"""Existing financial serializer over explicit values; no database or clock.

Adapters choose live/reference or verified frozen inputs. The same function
keeps components, quantities, missing-rate rules and rounding authoritative;
an asynchronous parent document must not invent a second price estimator.
"""

from copy import deepcopy

RATE_FIELDS = (
    'aws_batch_job_usd', 'aws_batch_object_usd_per_1000', 'aws_s3_put_list_usd_per_1000',
    'aws_s3_get_usd_per_1000', 'aws_glacier_bulk_retrieval_usd_per_gib',
    'aws_glacier_standard_retrieval_usd_per_gib', 'aws_deep_archive_bulk_retrieval_usd_per_gib',
    'aws_deep_archive_standard_retrieval_usd_per_gib', 'aws_transfer_out_usd_per_gib',
    'aws_restore_temp_standard_usd_per_gib_month', 'oci_put_usd_per_10000',
    'oci_get_usd_per_10000', 'oci_storage_usd_per_gib_month',
)
DECIMAL_GB_PER_GIB = 1024**3 / 1_000_000_000
PUBLIC_GB_RATE_FIELDS = frozenset((
    'aws_glacier_bulk_retrieval_usd_per_gib', 'aws_glacier_standard_retrieval_usd_per_gib',
    'aws_deep_archive_bulk_retrieval_usd_per_gib', 'aws_deep_archive_standard_retrieval_usd_per_gib',
    'aws_transfer_out_usd_per_gib', 'aws_restore_temp_standard_usd_per_gib_month',
))
PUBLIC_BATCH_MILLION_OBJECT_FIELD = 'aws_batch_object_usd_per_1000'
PRICING_FIELDS = ('currency', 'reference', 'updated_at', 'expected_restore_poll_cycles',
    'include_aws_transfer_out', 'include_oci_costs', *RATE_FIELDS)


def public_rate_value(field, value):
    if value is None:
        return None
    if field in PUBLIC_GB_RATE_FIELDS:
        return float(value)/DECIMAL_GB_PER_GIB
    if field == PUBLIC_BATCH_MILLION_OBJECT_FIELD:
        return float(value)*1000
    return float(value)


def internal_rate_value(field, value):
    if value is None:
        return None
    if field in PUBLIC_GB_RATE_FIELDS:
        return float(value)*DECIMAL_GB_PER_GIB
    if field == PUBLIC_BATCH_MILLION_OBJECT_FIELD:
        return float(value)/1000
    return float(value)


def public_rate_unit(field):
    if field == 'aws_batch_job_usd':
        return 'USD/job'
    if field == PUBLIC_BATCH_MILLION_OBJECT_FIELD:
        return 'USD/1,000,000 objects'
    if field in {'aws_s3_put_list_usd_per_1000', 'aws_s3_get_usd_per_1000'}:
        return 'USD/1,000 requests'
    if field == 'aws_restore_temp_standard_usd_per_gib_month':
        return 'USD/GB-month'
    if field in PUBLIC_GB_RATE_FIELDS:
        return 'USD/GB'
    return 'USD/unit'


def estimate_wave(*, wave_id, restore_tier, restore_days, connection_id, connection_label,
                  pricing, public, multipart_part_mib, preserve_s3_tags, cost_include_aws_transfer_out,
                  quantities, source_objects, observed_temp_gib_months):
    """Conservative estimate, never a promise of an AWS/OCI invoice.

    There are no implicit defaults for incomplete contractual inputs. Default
    configuration is an explicit adapter responsibility, just like validating
    the provenance of a frozen quantity vector and its temporal clock bound.
    """
    if pricing is not None and not set(PRICING_FIELDS) <= pricing.keys():
        raise ValueError('Incomplete wave pricing input')
    public = deepcopy(public)
    public_rates = public['rates']
    object_count = int(quantities.get('objects', 0))
    archive_objects = int(quantities.get('archive_objects', 0))
    total_bytes = int(quantities.get('bytes', 0))
    total_gib = total_bytes/1024**3
    glacier_gib = quantities.get('glacier_bytes', 0)/1024**3
    deep_gib = quantities.get('deep_archive_bytes', 0)/1024**3
    unpriced_archive_gib = quantities.get('unpriced_archive_bytes', 0)/1024**3
    oci_put_operations = int(quantities.get('oci_write_operations', 0))
    wave_pages = (object_count+999)//1000
    components, missing = [], []
    missing_by_category = {'one_time': [], 'recurring': [], 'optional': []}

    def add(key, label, quantity, unit, rate_field, divisor=1, category='one_time'):
        if not quantity:
            return
        custom_rate = pricing[rate_field] if pricing is not None else None
        rate = custom_rate if custom_rate is not None else public_rates.get(rate_field)
        display_quantity = quantity*DECIMAL_GB_PER_GIB if rate_field in PUBLIC_GB_RATE_FIELDS else quantity
        display_unit = unit.replace('GiB', 'GB') if rate_field in PUBLIC_GB_RATE_FIELDS else unit
        entry = dict(key=key, label=label, quantity=quantity, unit=unit,
            display_quantity=display_quantity, display_unit=display_unit,
            rate_field=rate_field, rate=rate, category=category,
            rate_display=public_rate_value(rate_field, rate), rate_unit=public_rate_unit(rate_field),
            rate_source='connection' if custom_rate is not None else ('aws_public' if rate is not None else 'missing'))
        if rate is None:
            entry['cost'] = None
            missing.append(rate_field)
            missing_by_category[category].append(rate_field)
        else:
            entry['cost'] = round((quantity/divisor)*float(rate), 6)
        components.append(entry)

    if archive_objects:
        add('batch_job', 'S3 Batch Operations job', 1, 'job', 'aws_batch_job_usd')
        add('batch_objects', 'S3 Batch Operations object tasks', archive_objects, 'objects', 'aws_batch_object_usd_per_1000', 1000)
        add('manifest_put', 'S3 manifest write', 1, 'requests', 'aws_s3_put_list_usd_per_1000', 1000)
        poll_cycles = pricing['expected_restore_poll_cycles'] if pricing is not None else 24
        add('restore_polling', 'S3 restore availability checks (HeadObject)', archive_objects*poll_cycles, 'requests', 'aws_s3_get_usd_per_1000', 1000)
        add('restore_temp', 'Temporary S3 Standard restored copy', (glacier_gib+deep_gib)*restore_days/30, 'GiB-month', 'aws_restore_temp_standard_usd_per_gib_month')
        retrieval_field = 'aws_glacier_bulk_retrieval_usd_per_gib' if restore_tier == 'BULK' else 'aws_glacier_standard_retrieval_usd_per_gib'
        add('glacier_retrieval', f'S3 Glacier {restore_tier} retrieval', glacier_gib, 'GiB', retrieval_field)
        retrieval_field = 'aws_deep_archive_bulk_retrieval_usd_per_gib' if restore_tier == 'BULK' else 'aws_deep_archive_standard_retrieval_usd_per_gib'
        add('deep_archive_retrieval', f'S3 Deep Archive {restore_tier} retrieval', deep_gib, 'GiB', retrieval_field)
    add('discovery', 'Allocated S3 discovery ListObjectsV2 pages', wave_pages, 'requests', 'aws_s3_put_list_usd_per_1000', 1000)
    add('source_reads', 'S3 object reads during transfer', object_count, 'requests', 'aws_s3_get_usd_per_1000', 1000)
    if preserve_s3_tags:
        add('tag_reads', 'S3 object-tag reads', object_count, 'requests', 'aws_s3_get_usd_per_1000', 1000)
    connection_allows_aws_transfer_out = pricing['include_aws_transfer_out'] if pricing is not None else True
    include_aws_transfer_out = cost_include_aws_transfer_out and connection_allows_aws_transfer_out
    include_oci_costs = pricing['include_oci_costs'] if pricing is not None else False
    if include_aws_transfer_out:
        add('aws_transfer_out', 'AWS data transfer out to OCI', total_gib, 'GiB', 'aws_transfer_out_usd_per_gib')
    if include_oci_costs:
        add('oci_writes', 'OCI Object Storage write operations', oci_put_operations, 'operations', 'oci_put_usd_per_10000', 10000)
        add('oci_storage', 'OCI destination storage (one month)', total_gib, 'GiB-month', 'oci_storage_usd_per_gib_month', category='recurring')
        add('deep_audit', 'Optional deep SHA-256 audit OCI reads', object_count, 'operations', 'oci_get_usd_per_10000', 10000, category='optional')
    def estimated(category):
        return round(sum(item['cost'] for item in components if item['category'] == category and item['cost'] is not None), 6)

    observed_temp_objects = int(quantities.get('observed_objects', 0))
    observed_temp_in_progress = int(quantities.get('in_progress_objects', 0))
    observed_temp_rate = pricing['aws_restore_temp_standard_usd_per_gib_month'] if pricing is not None else None
    if observed_temp_rate is None:
        observed_temp_rate = public_rates.get('aws_restore_temp_standard_usd_per_gib_month')
    observed_temp_cost = round(observed_temp_gib_months*float(observed_temp_rate), 6) if observed_temp_rate is not None else None
    return dict(wave_id=wave_id, connection_id=connection_id, connection_label=connection_label,
        currency=pricing['currency'].upper() if pricing is not None else public['currency'].upper(),
        pricing_reference=pricing['reference'] if pricing is not None else 'Public AWS Price List; no contractual overrides in test execution mode',
        pricing_updated_at=pricing['updated_at'] if pricing is not None else public.get('fetched_at'),
        global_pricing=public, complete=not missing_by_category['one_time'] and not unpriced_archive_gib,
        missing_rates=sorted(set(missing)), unpriced_archive_gib=round(unpriced_archive_gib, 6),
        totals=dict(one_time=estimated('one_time'), recurring_monthly=estimated('recurring'), optional_deep_audit=estimated('optional')),
        total_completeness=dict(one_time=not missing_by_category['one_time'] and not unpriced_archive_gib,
            recurring_monthly=not missing_by_category['recurring'], optional_deep_audit=not missing_by_category['optional']),
        quantities=dict(objects=object_count, archive_objects=archive_objects, bytes=total_bytes,
            source_inventory_objects=int(source_objects), multipart_part_mib=multipart_part_mib,
            estimated_poll_cycles=pricing['expected_restore_poll_cycles'] if pricing is not None else 24,
            oci_write_operations=oci_put_operations),
        observed_temporary_restore=dict(objects=observed_temp_objects, in_progress_objects=observed_temp_in_progress,
            gib_months=round(observed_temp_gib_months, 9), rate=observed_temp_rate, cost=observed_temp_cost,
            complete=observed_temp_objects == archive_objects and not observed_temp_in_progress,
            note='Valor observado até a transferência, expiração conhecida ou o instante atual; não substitui a estimativa de retenção solicitada.'),
        components=components)
