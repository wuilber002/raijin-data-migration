"""Explicit initial-page policy for a Root-frozen current report.

Not the recovery serializer or an HTTP option. Smaller initial windows preserve
their signed continuations and every long operational text keeps its descriptor.
"""

from types import SimpleNamespace

from app import console_report_records as records

ROOT = object()
VERSION = 1
TEXT_PREVIEW = 512
HISTORY_LIMITS = dict(tasks=10, restore_attempts=2,
    transfer_lane_segments=10, transfer_dispatch_batches=10)
REASON_LIMIT = 2
FAILURE_LIMIT = 5
MAX_SKELETON = 1_600_000
MAX_BODY = 2_000_000


def record(value):
    fields = vars(value).copy()
    lengths = dict(fields['report_text_lengths'])
    for field in records.TEXT_FIELDS-records.TEXT_LIMITS.keys():
        text = fields.get(field)
        if isinstance(text, str) and len(text) > TEXT_PREVIEW:
            lengths[field] = lengths.get(field, len(text))
            fields[field] = text[:TEXT_PREVIEW]
    fields['report_text_lengths'] = lengths
    return SimpleNamespace(**fields)


def wave(value):
    fields = vars(value).copy()
    fields['report_text_previews'] = dict(value.report_text_previews)
    reason = fields['restore_reapproval_reason']
    if isinstance(reason, str) and len(reason) > TEXT_PREVIEW:
        fields['restore_reapproval_reason'] = reason[:TEXT_PREVIEW]
        fields['report_text_previews']['restore_reapproval_reason'] = dict(truncated=True, preview_chars=TEXT_PREVIEW)
    return SimpleNamespace(**fields)


def diagnosis(view, attempt, published):
    if published is None:
        return None
    from app import console_batch_report, console_read_models as rm
    value = console_batch_report.page(view, attempt, limit=REASON_LIMIT)['diagnosis']
    # The dated diagnosis already proved the complete counter vector. The
    # smaller derived reason page must not change a single summary/counter.
    if any(value[name] != item for name, item in published.items() if name not in {'reasons', 'reason_pagination'}):
        raise rm.ProjectionUnavailable('Página inicial do diagnóstico não corresponde à publicação aplicada.')
    return value


def description():
    return dict(protocol=VERSION, text_preview_chars=TEXT_PREVIEW, history_limits=dict(HISTORY_LIMITS),
        reason_limit=REASON_LIMIT, failure_limit=FAILURE_LIMIT)
