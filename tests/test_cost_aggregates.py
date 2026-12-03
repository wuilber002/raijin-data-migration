"""Exact reversible financial parent units and existing source/project DTOs."""

from copy import deepcopy
from datetime import timedelta
import json
import random

import pytest
from sqlalchemy.orm import Session

from app import cost_aggregates as aggregates, main, console_read_panels as panels
from test_console_cost_adapter import cost_model, AT
from test_cost_pricing_reads_postgres import pricing_postgres


def estimate(identity=1, amount=1.000001, *, complete=True, currency='USD'):
    return dict(wave_id=identity, currency=currency, complete=complete,
        quantities=dict(objects=7), totals={key: amount for key in aggregates.TOTALS},
        total_completeness={key: complete for key in aggregates.TOTALS},
        observed_temporary_restore=dict(objects=2, in_progress_objects=1,
            gib_months=.123456789, cost=amount, complete=complete))


def fold(estimates):
    values, packets = aggregates.empty(), []
    for value in estimates:
        packet = aggregates.contribution(value)
        values = aggregates.combine(values, packet)
        packets.append(packet)
    return values, packets


def source(values, packets, *, unassigned_objects=0, unassigned_bytes=0):
    packets = sorted(packets, key=lambda packet: packet['wave_id'])
    return aggregates.source_contract(values, source_id=1, source_name='Source', connection_label='AWS',
        first_currency=packets[0]['currency'] if packets else None,
        unassigned_objects=unassigned_objects, unassigned_bytes=unassigned_bytes,
        wave_estimates=[aggregates.wave_row(packet) for packet in packets])


def test_packets_retain_only_fixed_financial_scalars_and_round_trip_exactly():
    item = estimate()
    item.update(pricing_reference='must-not-be-copied', global_pricing={'arbitrary':'provider payload'})
    packet = aggregates.contribution(item)
    assert set(packet) == {'version', 'wave_id', 'currency', 'metrics'}
    assert set(packet['metrics']) == aggregates.FIELDS
    assert all(type(value) is int for value in packet['metrics'].values())
    assert 'must-not' not in json.dumps(packet) and 'provider' not in json.dumps(packet)
    assert json.loads(json.dumps(packet)) == packet
    assert packet['metrics']['one_time_micros'] == 1000001
    assert packet['metrics']['observed_gib_nanos'] == 123456789


@pytest.mark.parametrize('change', [dict(namespace='other-namespace'), dict(scope='project'), dict(identity=2),
    dict(financial_version=2), dict(quantity_generation='b'*32), dict(quantity_policy_version=2), dict(part_mib=16)])
def test_parent_basis_tracks_policy_changes_not_a_rolling_quantity_head_counter(change):
    values = dict(namespace='derived-namespace', scope='source', identity=1, financial_version=1,
        quantity_generation='a'*32, quantity_policy_version=1, part_mib=64)
    original = aggregates.basis_version(**values)
    assert len(original) == 64 and original == aggregates.basis_version(**dict(reversed(list(values.items()))))
    assert original != aggregates.basis_version(**(values | change))
    with pytest.raises(TypeError):
        aggregates.basis_version(**values, quantity_version=123)


@pytest.mark.parametrize('change', [dict(namespace=''), dict(scope='wave'), dict(identity=0), dict(identity=True),
    dict(financial_version=False), dict(quantity_generation='unknown'), dict(quantity_policy_version=0), dict(part_mib=1)])
def test_parent_basis_refuses_unknown_or_coerced_policy_identity(change):
    values = dict(namespace='derived-namespace', scope='source', identity=1, financial_version=1,
        quantity_generation='a'*32, quantity_policy_version=1, part_mib=64)
    with pytest.raises(ValueError):
        aggregates.basis_version(**(values | change))


def test_compensated_replacement_and_removal_do_not_need_siblings_or_mutate_the_old_state():
    values, packets = fold([estimate(1), estimate(2, 5.25, complete=False)])
    before = deepcopy(values)
    updated = aggregates.contribution(estimate(2, 9.25))
    result = aggregates.combine(aggregates.combine(values, packets[1], sign=-1), updated)
    reference, _ = fold([estimate(1), estimate(2, 9.25)])
    assert result == reference and values == before
    assert aggregates.combine(aggregates.combine(result, packets[0], sign=-1), updated, sign=-1) == aggregates.empty()
    with pytest.raises(ValueError):
        aggregates.combine(aggregates.empty(), packets[0], sign=-1)
    assert values == before


def test_empty_source_is_unknown_while_empty_project_is_known_zero_and_complete():
    result = source(aggregates.empty(), [], unassigned_objects=12, unassigned_bytes=2**60+1)
    assert result['currency'] == 'USD' and not result['complete']
    assert result['unassigned_bytes'] == 2**60+1
    assert all(value is None for value in result['totals'].values())
    assert result['observed_temporary_restore']['cost'] is None
    assert not any(result['total_completeness'].values())
    project = aggregates.project_contract(aggregates.empty(), first_currency=None)
    assert project['one_time'] == 0 and project['waves'] == 0 and project['complete']


def test_nulls_incompleteness_and_unassigned_objects_keep_their_distinct_semantics():
    first, second = estimate(1), estimate(2, complete=False)
    second['totals']['recurring_monthly'] = None
    second['observed_temporary_restore']['cost'] = None
    values, packets = fold([first, second])
    result = source(values, packets, unassigned_objects=1, unassigned_bytes=0)
    assert result['totals']['one_time'] == 2.000002
    assert result['totals']['recurring_monthly'] is None
    assert result['observed_temporary_restore']['cost'] is None
    assert not result['complete'] and not any(result['total_completeness'].values())
    project = aggregates.project_contract(values, first_currency='USD')
    assert project['recurring_monthly'] == 1.000001 and not project['complete']


def test_existing_first_wave_currency_rule_is_preserved_without_implicit_conversion():
    values, packets = fold([estimate(2, 2, currency='BRL'), estimate(1, 3, currency='EUR')])
    result = source(values, packets)
    assert result['currency'] == 'EUR' and result['totals']['one_time'] == 5
    assert [row['wave_id'] for row in result['wave_estimates']] == [1, 2]
    assert aggregates.project_contract(values, first_currency='EUR')['currency'] == 'EUR'


def test_contribution_updates_are_order_independent_at_the_public_decimal_precision():
    randomizer = random.Random(20261203)
    estimates = [estimate(identity, randomizer.randint(0, 1000000)/1000000,
        complete=bool(identity % 3)) for identity in range(1, 1001)]
    values, packets = fold(estimates)
    result = source(values, packets)
    expected = round(sum(item['totals']['one_time'] for item in estimates), 6)
    assert result['totals']['one_time'] == expected
    randomizer.shuffle(packets)
    second = aggregates.empty()
    for packet in packets:
        second = aggregates.combine(second, packet)
    assert second == values
    for packet in packets:
        second = aggregates.combine(second, packet, sign=-1)
    assert second == aggregates.empty()


def test_large_counters_are_exact_and_small_financial_units_are_not_lost_after_compensation():
    item = estimate(1, 1000000000)
    item['quantities']['objects'] = 2**60+1
    small = estimate(2, .000001)
    values, packets = fold([item, small])
    assert values['estimated_objects'] == 2**60+8
    assert values['one_time_micros'] == 1000000000000001
    remainder = aggregates.combine(values, packets[0], sign=-1)
    assert source(remainder, [packets[1]])['totals']['one_time'] == .000001


@pytest.mark.parametrize('field,value', [('one_time', float('nan')), ('one_time', float('inf')),
    ('one_time', -.000001), ('one_time', True), ('one_time', .0000001), ('one_time', 10**500)])
def test_invalid_or_unversioned_financial_precision_is_not_silently_rounded(field, value):
    item = estimate()
    item['totals'][field] = value
    with pytest.raises(ValueError):
        aggregates.contribution(item)


@pytest.mark.parametrize('damage', ['version', 'bool-version', 'foreign-field', 'negative', 'partial', 'two-waves', 'identity'])
def test_corrupted_checkpoints_or_packets_fail_closed(damage):
    packet = aggregates.contribution(estimate())
    if damage == 'version': packet['version'] += 1
    elif damage == 'bool-version': packet['version'] = True
    elif damage == 'foreign-field': packet['raw_provider_payload'] = 'must-not-be-accepted'
    elif damage == 'negative': packet['metrics']['waves'] = -1
    elif damage == 'partial': del packet['metrics']['observed_cost_nulls']
    elif damage == 'two-waves': packet['metrics']['waves'] = 2
    else: packet['wave_id'] = 0
    with pytest.raises(ValueError):
        aggregates.combine(aggregates.empty(), packet)


@pytest.mark.parametrize('configured', [False, True])
def test_parent_contracts_match_independent_existing_source_and_project_responses(cost_model, configured):
    if configured:
        with Session(cost_model) as session:
            session.add(main.CostPricing(aws_connection_id=1, currency='EUR', include_oci_costs=True,
                expected_restore_poll_cycles=8, **{key:.002 for key in main.PRICING_RATE_FIELDS}))
            session.commit()
    with Session(cost_model) as session, panels.at_time(AT+timedelta(seconds=1)):
        estimates = [main.wave_cost_estimate(session, session.get(main.Wave, identity)) for identity in (1, 2, 3)]
        expected_source = main.get_source_cost_estimate(1, session)
        expected_project = main.migration_project_metrics(session, session.get(main.MigrationProject, 1), include_costs=True)['cost']
        source_model = session.get(main.Source, 1)
        name, label = source_model.name, source_model.aws_connection.label
    values, packets = fold(estimates)
    actual_source = aggregates.source_contract(values, source_id=1, source_name=name, connection_label=label,
        first_currency=packets[0]['currency'], unassigned_objects=int(expected_source['unassigned_objects']),
        unassigned_bytes=int(expected_source['unassigned_bytes']), wave_estimates=[aggregates.wave_row(packet) for packet in packets])
    assert actual_source == expected_source
    assert aggregates.project_contract(values, first_currency=packets[0]['currency']) == expected_project
