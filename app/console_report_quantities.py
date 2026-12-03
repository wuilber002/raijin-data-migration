"""Exact report vectors over an applied compact object packet.

No SQL, price, settings, provider call or business decision belongs here.
Archive membership deliberately matches the report's existing SQL predicate,
not the more permissive normalized Python helper used by other consumers.
"""

VERSION = 1
HINT_FIELDS = frozenset({'report_v', 'report_error'})
METRICS = ('objects', 'bytes', 'archive_objects', 'archive_bytes',
    'integrity_verified_objects', 'integrity_failed_objects')


class ReportInputPending(RuntimeError):
    """An old packet needs the ordinary bounded identity replay, not a guess."""


def encode_hint(row):
    if not {'integrity_error', 'integrity_verified_at'} <= row.keys():
        return {}
    # SQL IS NOT NULL includes the empty string. Existing audit_error is
    # deliberately truthiness-based for its own, different public contract.
    return dict(report_v=VERSION, **({'report_error': True} if row['integrity_error'] is not None else {}))


def quantities(payload, *, archive_classes, archive_statuses):
    if (not isinstance(payload, dict) or type(payload.get('report_v')) is not int
            or payload['report_v'] != VERSION):
        raise ReportInputPending('Exact report integrity input is missing')
    if not {'s', 'w', 'b', 'k', 'a'} <= payload.keys():
        raise ReportInputPending('Incomplete report object packet')
    size = payload['b'] if payload['b'] is not None else 0
    if (type(size) is not int or size < 0 or type(payload['s']) is not int or payload['s'] <= 0
            or (payload['w'] is not None and (type(payload['w']) is not int or payload['w'] <= 0))
            or ('report_error' in payload and type(payload['report_error']) is not bool)):
        raise ValueError('Invalid report object quantities')
    archive = payload['k'] in archive_classes or (
        payload['k'] == 'INTELLIGENT_TIERING' and payload['a'] in archive_statuses)
    return dict(objects=1, bytes=size, archive_objects=int(archive), archive_bytes=size if archive else 0,
        integrity_verified_objects=int(payload.get('fact_verified_at') is not None),
        integrity_failed_objects=int(payload.get('report_error', False)))


def empty():
    return dict.fromkeys(METRICS, 0)
