"""Freeze pre-refactor semantics before adding a mutable-result projection."""

from collections import Counter
from itertools import product
import random

import pytest
from sqlalchemy import delete

from app import main, restore_diagnostics as diagnostics
from test_restored_transfer_priority import session


def legacy(rows):
    """Independent reference copied from the stable diagnostic algorithm."""
    raw_succeeded = accepted_equivalent = unexpected_failed = pending = 0
    grouped = {}
    for result, object_key in rows:
        status = (result['task_status'] or 'PENDING').upper()
        code = result['error_code'] or ('PENDING_EVIDENCE' if status == 'PENDING' else 'UNKNOWN')
        if status == 'SUCCEEDED':
            raw_succeeded += 1
            continue
        if status == 'PENDING':
            pending += 1
        elif code == 'RestoreAlreadyInProgress':
            accepted_equivalent += 1
        else:
            unexpected_failed += 1
        message = (result['error_message'] or 'No detail returned by AWS').split(' (Service:', 1)[0][:500]
        reason = grouped.setdefault((code, result['http_status'], message), {
            'code': code, 'http_status': result['http_status'], 'message': message, 'count': 0, 'sample_keys': []})
        reason['count'] += 1
        if len(reason['sample_keys']) < 3:
            reason['sample_keys'].append(object_key)
    reasons = sorted(grouped.values(), key=lambda item: (-item['count'], item['code']))
    action_required = bool(unexpected_failed or pending)
    if action_required:
        leading = reasons[0] if reasons else {'code': 'UNKNOWN', 'count': unexpected_failed+pending}
        summary = f"{leading['count']} object(s) reported {leading['code']}"
        recommendation = 'Review the AWS reason below, correct the cause, then reprocess only this wave.'
    elif accepted_equivalent:
        summary = (f'{accepted_equivalent} object(s) were already being restored; AWS returned '
                   'RestoreAlreadyInProgress and no duplicate restore is required')
        recommendation = 'Continue availability polling; do not submit another restore job.'
    else:
        summary = 'All object restore requests were accepted by AWS'
        recommendation = 'Continue availability polling.'
    return {'raw_succeeded': raw_succeeded, 'accepted_equivalent': accepted_equivalent,
        'effective_accepted': raw_succeeded+accepted_equivalent, 'unexpected_failed': unexpected_failed,
        'pending_evidence': pending, 'action_required': action_required, 'summary': summary,
        'recommended_action': recommendation, 'reasons': reasons}


def result(status=None, code=None, http=None, message=None):
    return dict(task_status=status, error_code=code, http_status=http, error_message=message)


def test_status_precedence_message_boundaries_and_unknown_values_match_stable_algorithm():
    statuses = (None, '', 'PENDING', 'pending', 'SUCCEEDED', 'succeeded', 'SUCCEEDED ', ' PENDING', 'FAILED', 'unknown')
    codes = (None, '', 'RestoreAlreadyInProgress', 'AccessDenied', 'UNKNOWN', 'échec')
    messages = (None, '', 'reason', 'reason (Service: S3, detail)', 'x'*501, 'é'*501, ' (Service: S3)')
    rows = [(result(*values), f'key-{identity}') for identity, values in enumerate(
        product(statuses, codes, (None, 200, 403), messages))]
    assert diagnostics.fold(rows) == legacy(rows)
    assert diagnostics.fold([]) == legacy([])
    for row in rows:
        assert diagnostics.fold([row]) == legacy([row])


def test_ties_keep_first_result_identity_and_samples_are_first_three_not_sorted_keys():
    rows = [(result('FAILED', 'SameCode', 500, 'second lexical'), 'z'),
            (result('FAILED', 'SameCode', 403, 'first lexical'), 'a'),
            (result('FAILED', 'SameCode', 500, 'second lexical'), 'c'),
            (result('FAILED', 'SameCode', 403, 'first lexical'), 'b')]
    actual = diagnostics.fold(rows)
    assert actual == legacy(rows)
    assert actual['reasons'][0]['http_status'] == 500
    assert actual['reasons'][0]['sample_keys'] == ['z', 'c']
    repeated = diagnostics.fold([(rows[0][0], key) for key in ['z', 'a', 'm', 'b', 'c']])
    assert repeated['reasons'][0]['sample_keys'] == ['z', 'a', 'm']
    assert repeated['reasons'][0]['count'] == 5


def test_effective_acceptance_does_not_hide_pending_or_rewrite_the_leading_reason():
    rows = [(result('FAILED', 'RestoreAlreadyInProgress'), str(identity)) for identity in range(4)]
    rows.append((result('PENDING', 'RestoreAlreadyInProgress'), 'not-yet-confirmed'))
    actual = diagnostics.fold(rows)
    assert actual == legacy(rows)
    assert actual['action_required'] and actual['pending_evidence'] == 1
    assert actual['effective_accepted'] == 4
    assert actual['summary'] == '5 object(s) reported RestoreAlreadyInProgress'


def test_result_contributions_are_compensable_for_updates_reimports_and_deletes():
    randomizer = random.Random(64015)
    current, counters, groups = {}, Counter(), Counter()
    choices = [result(), result('SUCCEEDED', 'AccessDenied'), result('FAILED', 'RestoreAlreadyInProgress'),
               result('FAILED', 'AccessDenied', 403, 'denied'), result('FAILED', 'AccessDenied', 403, 'corrected')]
    for _ in range(1000):
        identity, after = randomizer.randrange(25), randomizer.choice([None, *choices])
        before = current.pop(identity, None)
        for packet, sign in ((before, -1), (after, 1)):
            if packet is None:
                continue
            counter, reason = diagnostics.contribution(**packet)
            counters[counter] += sign
            if reason is not None:
                groups[diagnostics.reason_identity(reason)] += sign
        if after is not None:
            current[identity] = after
        expected = legacy([(packet, str(identity)) for identity, packet in sorted(current.items())])
        assert {name: counters[name] for name in diagnostics.COUNTERS} == {
            name: expected[name] for name in diagnostics.COUNTERS}
        assert +groups == Counter({diagnostics.reason_identity((reason['code'], reason['http_status'], reason['message'])):
                                  reason['count'] for reason in expected['reasons']})
        assert all(value >= 0 for value in counters.values())
        assert all(value >= 0 for value in groups.values())


def test_reason_identity_is_bounded_and_preserves_exact_group_distinctions():
    reasons = [('A|B', None, 'C'), ('A', None, 'B|C'), ('A', 403, 'B|C'),
               ('A', None, 'é'), ('A', None, 'e\u0301')]
    identities = {diagnostics.reason_identity(reason) for reason in reasons}
    assert len(identities) == len(reasons)
    assert all(len(identity) == 64 and set(identity) <= set('0123456789abcdef') for identity in identities)


@pytest.mark.parametrize('prefix', [0, 490, 499, 500, 501])
def test_provider_suffix_at_truncation_boundary_preserves_original_message(prefix):
    packet = result('FAILED', 'AccessDenied', 403, 'x'*prefix+' (Service: S3, arbitrary suffix)')
    actual = diagnostics.fold([(packet, 'key')])
    assert actual == legacy([(packet, 'key')])
    assert actual['reasons'][0]['message'] == 'x'*min(prefix, 500)


@pytest.mark.parametrize('bad', [-1, 1.5, True])
def test_composer_refuses_malformed_or_negative_compensated_counts(bad):
    with pytest.raises(ValueError):
        diagnostics.diagnosis(dict.fromkeys(diagnostics.COUNTERS, bad), [])


def test_live_database_diagnostic_stays_authoritative_after_result_correction_and_deletion(session):
    source = main.Source(name='batch-contract', s3_bucket='source', destination_bucket='target', aws_region='us-east-1')
    wave = main.Wave(source=source, name='wave', max_bytes=1024, restore_days=7, restore_tier='BULK')
    session.add(wave)
    session.flush()
    attempt = main.RestoreAttempt(wave_id=wave.id, aws_region='us-east-1', expected_objects=2)
    objects = [main.ObjectRecord(source_id=source.id, wave_id=wave.id, object_key=f'key-{identity}',
                               size_bytes=100) for identity in range(2)]
    session.add_all([attempt, *objects])
    session.flush()
    pending = main.RestoreObjectResult(attempt_id=attempt.id, object_id=objects[0].id, task_status='PENDING')
    failed = main.RestoreObjectResult(attempt_id=attempt.id, object_id=objects[1].id,
                                    task_status='FAILED', error_code='AccessDenied', http_status=403)
    session.add_all([pending, failed])
    session.commit()
    before = main.restore_result_diagnostics(session, attempt.id)
    assert before['pending_evidence'] == before['unexpected_failed'] == 1
    pending.task_status = 'SUCCEEDED'
    failed.error_code = 'RestoreAlreadyInProgress'
    session.commit()
    after = main.restore_result_diagnostics(session, attempt.id)
    assert after['effective_accepted'] == 2 and not after['action_required']
    session.execute(delete(main.RestoreObjectResult).where(main.RestoreObjectResult.id == failed.id))
    session.commit()
    after = main.restore_result_diagnostics(session, attempt.id)
    assert after['raw_succeeded'] == 1 and after['accepted_equivalent'] == 0
    assert after['reasons'] == []
