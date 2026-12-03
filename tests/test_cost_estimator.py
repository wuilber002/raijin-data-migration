"""Full financial DTO parity with the pre-extraction estimator, without SQL."""

import ast
from copy import deepcopy
from datetime import datetime, timezone
from itertools import product
from pathlib import Path
from random import Random
from types import SimpleNamespace

import pytest

from app import cost_estimator as estimator
from legacy_wave_cost_reference import legacy_estimate


def inputs(*, custom=True, empty=False, size=2**53+123):
    pricing = {field: None for field in estimator.RATE_FIELDS}
    pricing.update(currency='usd', reference='Contract version',
        updated_at=datetime(2026, 12, 1, tzinfo=timezone.utc),
        expected_restore_poll_cycles=17, include_aws_transfer_out=True, include_oci_costs=True)
    pricing.update(aws_s3_get_usd_per_1000=0, aws_transfer_out_usd_per_gib=.125,
        oci_put_usd_per_10000=.005, oci_storage_usd_per_gib_month=.025)
    return dict(wave_id=64, restore_tier='BULK', restore_days=4,
        connection_id=2 if custom else None,
        connection_label='AWS account' if custom else 'AWS public Price List (test execution)',
        pricing=pricing if custom else None,
        public=dict(currency='usd', fetched_at='2026-12-01T01:00:00+00:00',
            rates={field: .000000123*(index+1) for index, field in enumerate(estimator.RATE_FIELDS)},
            missing=['oci_get_usd_per_10000'], reference='Public catalogue'),
        multipart_part_mib=64, preserve_s3_tags=True, cost_include_aws_transfer_out=True,
        quantities={} if empty else dict(objects=2**32+17, archive_objects=2417,
            bytes=size, glacier_bytes=size//3, deep_archive_bytes=size//5,
            unpriced_archive_bytes=0, oci_write_operations=2**34+13,
            observed_objects=7, in_progress_objects=3),
        source_objects=2**40+1, observed_temp_gib_months=.123456789123)


def historical(values):
    return legacy_estimate(
        source=SimpleNamespace(aws_connection_id=values['connection_id'],
            aws_connection=SimpleNamespace(label=values['connection_label']) if values['connection_id'] else None),
        wave=SimpleNamespace(id=values['wave_id'], restore_tier=values['restore_tier'], restore_days=values['restore_days']),
        pricing=SimpleNamespace(**values['pricing']) if values['pricing'] is not None else None,
        public=values['public'], settings=SimpleNamespace(
            multipart_part_size_mib=values['multipart_part_mib'], preserve_s3_tags=values['preserve_s3_tags'],
            cost_include_aws_transfer_out=values['cost_include_aws_transfer_out']),
        quantities=values['quantities'], source_objects=values['source_objects'],
        observed_temp_gib_months=values['observed_temp_gib_months'])


@pytest.mark.parametrize('custom,empty,tier,tags,transfer', product(
    (False, True), (False, True), ('BULK', 'STANDARD', 'EXPEDITED'), (False, True), (False, True)))
def test_entire_dto_matches_frozen_legacy_formula(custom, empty, tier, tags, transfer):
    values = inputs(custom=custom, empty=empty)
    values.update(restore_tier=tier, preserve_s3_tags=tags, cost_include_aws_transfer_out=transfer)
    before = deepcopy(values)
    assert estimator.estimate_wave(**values) == historical(values)
    assert values == before


@pytest.mark.parametrize('scenario', ('unpriced', 'zero-rates', 'oci-disabled', 'egress-disabled',
    'polling-zero', 'no-retention', 'observed-complete', 'unknown-archive', 'incomplete-recurring', 'eur'))
def test_missing_rates_flags_and_observed_storage_keep_their_exact_semantics(scenario):
    values = inputs()
    pricing, quantities = values['pricing'], values['quantities']
    if scenario == 'unpriced':
        values['public']['rates'] = {}
        pricing.update({field: None for field in estimator.RATE_FIELDS})
    elif scenario == 'zero-rates':
        pricing.update({field: 0 for field in estimator.RATE_FIELDS})
    elif scenario == 'oci-disabled':
        pricing['include_oci_costs'] = False
    elif scenario == 'egress-disabled':
        pricing['include_aws_transfer_out'] = False
    elif scenario == 'polling-zero':
        pricing['expected_restore_poll_cycles'] = 0
    elif scenario == 'no-retention':
        values['restore_days'] = 0
    elif scenario == 'observed-complete':
        quantities.update(observed_objects=quantities['archive_objects'], in_progress_objects=0)
    elif scenario == 'unknown-archive':
        quantities['unpriced_archive_bytes'] = 2**40+1
    elif scenario == 'incomplete-recurring':
        del values['public']['rates']['oci_storage_usd_per_gib_month']
        pricing['oci_storage_usd_per_gib_month'] = None
    elif scenario == 'eur':
        pricing['currency'] = 'eur'
    assert estimator.estimate_wave(**values) == historical(values)


def test_seeded_large_vectors_preserve_component_order_rounding_and_totals():
    random = Random(20261203)
    for _ in range(160):
        values = inputs(custom=bool(random.randrange(2)), size=random.randrange(2**20, 2**60))
        values['quantities'].update(objects=random.randrange(2**35), archive_objects=random.randrange(2**18),
            observed_objects=random.randrange(2**18), in_progress_objects=random.randrange(2**18))
        values['observed_temp_gib_months'] = random.random()*2**26
        for field in estimator.RATE_FIELDS:
            if random.randrange(3) == 0:
                values['public']['rates'].pop(field, None)
            if values['pricing'] is not None and random.randrange(2):
                values['pricing'][field] = random.random()*100
        assert estimator.estimate_wave(**values) == historical(values)


def test_returned_public_metadata_does_not_alias_the_frozen_inputs():
    values = inputs()
    before = deepcopy(values)
    document = estimator.estimate_wave(**values)
    document['global_pricing']['rates'].clear()
    document['global_pricing']['missing'].append('must not alter input')
    document['quantities']['objects'] = -1
    assert values == before


@pytest.mark.parametrize('field', estimator.PRICING_FIELDS)
def test_incomplete_explicit_pricing_is_rejected_instead_of_silently_defaulted(field):
    values = inputs()
    del values['pricing'][field]
    with pytest.raises(ValueError, match='Incomplete wave pricing input'):
        estimator.estimate_wave(**values)


def test_pure_estimator_has_no_database_provider_or_clock_dependencies():
    module = ast.parse(Path(estimator.__file__).read_text())
    imports = [node.module for node in ast.walk(module) if isinstance(node, ast.ImportFrom)]
    imports += [name.name for node in ast.walk(module) if isinstance(node, ast.Import) for name in node.names]
    assert imports == ['copy']
    assert not any(isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute)
        and node.func.attr in {'now', 'utcnow', 'execute', 'scalar', 'commit'} for node in ast.walk(module))
