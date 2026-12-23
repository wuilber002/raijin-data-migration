"""Exact Batch-result semantics shared by live decisions and read producers.

This module performs no I/O and establishes no evidence-completeness guarantee.
Callers must supply the authoritative rows (operational decisions) or prove
derived generation/capture coverage (future persisted report publication).
PENDING results can be corrected/reimported; contributions are replacements,
not append-only events. HTTP readers must not call the legacy row fold to
rebuild a report on demand.
"""

import hashlib
import json
import re

VERSION = 1
ACCEPTED_EQUIVALENT_ERROR_CODES = frozenset({'RestoreAlreadyInProgress'})
COUNTERS = ('raw_succeeded', 'accepted_equivalent', 'unexpected_failed', 'pending_evidence')


def pending_evidence_failure(message):
    return bool(re.fullmatch(r'S3 Batch restore requires operator action: [1-9][0-9]* object\(s\) reported '
                             r'PENDING_EVIDENCE; [0-9]+/[1-9][0-9]* requests are accepted or already in progress',
                             message or ''))


def contribution(task_status, error_code, http_status, error_message):
    """One replaceable counter and optional reason; preserve legacy spelling.

    In particular, uppercase without trimming and prefer PENDING over an
    accepted-equivalent error. Successful rows ignore even contradictory
    provider error fields. These details affect live restore acceptance.
    """
    status = (task_status or 'PENDING').upper()
    code = error_code or ('PENDING_EVIDENCE' if status == 'PENDING' else 'UNKNOWN')
    if status == 'SUCCEEDED':
        return 'raw_succeeded', None
    if status == 'PENDING':
        counter = 'pending_evidence'
    elif code in ACCEPTED_EQUIVALENT_ERROR_CODES:
        counter = 'accepted_equivalent'
    else:
        counter = 'unexpected_failed'
    message = (error_message or 'No detail returned by AWS').split(' (Service:', 1)[0][:500]
    return counter, (code, http_status, message)


def reason_identity(reason):
    """Bounded opaque identity for a derived index, not replacement evidence.

    Keep the exact tuple beside this identity in a derived result packet and
    check it when composing. The identifier never substitutes for the reason
    text or determines its display order.
    """
    return hashlib.sha256(json.dumps(reason, ensure_ascii=True, separators=(',', ':'),
                                    allow_nan=False).encode('utf-8')).hexdigest()


def diagnosis(counts, reasons):
    """Compose an existing DTO from proven counts and canonically ordered reasons.

    Ordering is (-count, code, first result identity), with the final tie
    inherited from the legacy row-ID traversal. This helper does not silently
    cap histories or claim a partial reason list is a complete public report.
    """
    raw, equivalent, failed, pending = (counts[name] for name in COUNTERS)
    if any(type(value) is not int or value < 0 for value in (raw, equivalent, failed, pending)):
        raise ValueError('Invalid Batch diagnostic counts')
    action_required = bool(failed or pending)
    if action_required:
        leading = reasons[0] if reasons else {'code': 'UNKNOWN', 'count': failed+pending}
        summary = f"{leading['count']} object(s) reported {leading['code']}"
        recommendation = 'Review the AWS reason below, correct the cause, then reprocess only this wave.'
    elif equivalent:
        summary = (f'{equivalent} object(s) were already being restored; AWS returned '
                   'RestoreAlreadyInProgress and no duplicate restore is required')
        recommendation = 'Continue availability polling; do not submit another restore job.'
    else:
        summary = 'All object restore requests were accepted by AWS'
        recommendation = 'Continue availability polling.'
    return {'raw_succeeded': raw, 'accepted_equivalent': equivalent,
            'effective_accepted': raw+equivalent, 'unexpected_failed': failed,
            'pending_evidence': pending, 'action_required': action_required,
            'summary': summary, 'recommended_action': recommendation, 'reasons': reasons}


def fold(rows):
    """Authoritative legacy fold of (result mapping, object key), in result-ID order.

    Retained for the operational caller until the console's separate bounded
    producer is complete. No database access or changes to acceptance policy.
    """
    counts, grouped = dict.fromkeys(COUNTERS, 0), {}
    for result, object_key in rows:
        counter, reason = contribution(result['task_status'], result['error_code'],
                                       result['http_status'], result['error_message'])
        counts[counter] += 1
        if reason is None:
            continue
        code, http_status, message = reason
        group = grouped.setdefault(reason, {'code': code, 'http_status': http_status,
                                           'message': message, 'count': 0, 'sample_keys': []})
        group['count'] += 1
        if len(group['sample_keys']) < 3:
            group['sample_keys'].append(object_key)
    return diagnosis(counts, sorted(grouped.values(), key=lambda item: (-item['count'], item['code'])))
