"""Independent complete comparison of a current published wave report.

Expected values are the legacy original-data serializer and original metadata,
not the Root serializer, vector cells or its preview codec. Public readers are
the subjects under test. Administrative byte/time admission is mandatory.
"""

from copy import deepcopy
from datetime import datetime, timezone
import re

from fastapi.encoders import jsonable_encoder

from app.console_current_report_inputs import FIELDS

LIMITS = dict(tasks=10, restore_attempts=2, transfer_lane_segments=10, transfer_dispatch_batches=10)
FIXED_TEXT = dict(kind=80, state=80, job_id=129, aws_region=64, job_status=64, priority_band=16)
NUMBERS = frozenset(('attempts', 'expected_objects', 'succeeded_objects', 'failed_objects', 'batch_describe_requests',
    'completion_report_list_requests', 'completion_report_get_requests', 'worker_slot', 'bytes_transferred', 'object_count',
    'priority_score', 'object_limit', 'byte_limit', 'bytes_planned', 'worker_target', 'preempted_batch_id'))
OPTIONAL_NUMBERS = {'worker_slot', 'preempted_batch_id'}
TEMPORAL = {'transfer_lane_segments', 'transfer_dispatch_batches'}
EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)
TIMESTAMPS = frozenset(('at', 'created_at', 'completed_at', 'started_at', 'nearest_expiry_at', 'transfer_started_at',
    'transfer_completed_at', 'requested_at', 'first_available_at', 'last_available_at', 'earliest_expiry_at',
    'latest_expiry_at', 'last_poll_at', 'detected_at', 'sampled_at', 'computed_at', 'reassimilated_at'))


class Mismatch(ValueError):
    """Stable codes only: never expose evidence, keys, values or signed tokens."""


def require(condition, code):
    if not condition: raise Mismatch(code)


def _date(value):
    if isinstance(value, str) and re.fullmatch(r'\d{4}-\d\d-\d\d[T ]\d\d:\d\d:\d\d(?:\.\d+)?(?:Z|[+-]\d\d:\d\d)?', value):
        try:
            stamp = datetime.fromisoformat(value.replace('Z', '+00:00'))
            return stamp.replace(tzinfo=stamp.tzinfo or timezone.utc).astimezone(timezone.utc)
        except ValueError: pass
    return value


def same(left, right, field=None, *, normalize_timestamps=True):
    """Compare typed contracts, or literal evidence with clock coercion off.

    Provider JSON and preserved business content can use timestamp-shaped
    field names without declaring them as report clocks. Their callers must
    use literal comparison, not infer semantics from a key named ``at``.
    """
    if type(left) is not type(right): return False
    if isinstance(left, dict): return left.keys() == right.keys() and all(
        same(left[key], right[key], key, normalize_timestamps=normalize_timestamps) for key in left)
    if isinstance(left, list): return len(left) == len(right) and all(
        same(a, b, field, normalize_timestamps=normalize_timestamps) for a, b in zip(left, right))
    if normalize_timestamps and isinstance(left, str) and field in TIMESTAMPS: return _date(left) == _date(right)
    return left == right


class Reference:
    require, same = staticmethod(require), staticmethod(same)

    def __init__(self, inputs, current, candidate, original, records, objects, wave):
        self.inputs, self.connection, self.current = inputs, inputs.connection, current
        self.wave, self.candidate, self.original = inputs.wave, candidate, original
        self.records, self.objects, self.original_wave = records, objects, wave
        self.checked_rows = self.checked_pages = self.checked_files = self.checked_text_chunks = 0

    def check(self): return self.inputs.check()

    def _ordered(self, kind):
        def key(row):
            at = _date(row['started_at']) if row.get('started_at') else EPOCH
            return (at, row['id']) if kind in TEMPORAL else row['id']
        return sorted(self.records[kind], key=key, reverse=True)

    def _row(self, kind, row, bound):
        output, lengths = dict(id=row['id'], wave_id=row['wave_id']), {}
        for field in FIELDS[kind]:
            value = row[field]
            if isinstance(value, str):
                if field in FIXED_TEXT: require(len(value) <= FIXED_TEXT[field], 'ORIGINAL_METADATA_INVALID')
                elif len(value) > bound: lengths[field], value = len(value), value[:bound]
            if value is None and field in NUMBERS-OPTIONAL_NUMBERS: value = 0
            output[field] = value
        output['report_text_lengths'] = lengths
        return output

    def text(self, kind, identity, field, full):
        from app import console_report_text as texts
        offset = 0
        while True:
            self.check()
            value = texts.chunk(self.connection, self.wave, kind, identity, field, offset=offset, limit=8192)
            self.checked_text_chunks += 1
            expected = full[offset:offset+8192]
            following = offset+8192 if offset+8192 < len(full) else None
            require(value['wave_id'] == self.wave and value['entity_type'] == kind and value['entity_id'] == identity
                and value['field'] == field and value['offset'] == offset and value['more'] is (following is not None)
                and value['reference'] == 'CURRENT_OPERATIONAL_TEXT' and value['consistency'] == 'CURRENT_CHUNK_ONLY'
                and value['text'] == expected and value['next_offset'] == following
                and not value['offset_limit_reached'], 'REPORT_TEXT_MISMATCH')
            if following is None: break
            offset = following

    def histories(self):
        from app import console_report_records as records, console_report_history_pages as pages
        from app import console_report_page_tokens as tokens
        catalog = self.candidate.get('history_pages', {})
        require(isinstance(catalog, dict) and not set(catalog)-set(LIMITS)-{'waves'}, 'HISTORY_CONTROL_MISMATCH')
        expected_controls = {}
        for kind, limit in LIMITS.items():
            self.check()
            original = self._ordered(kind)
            initial = [self._row(kind, row, 512) for row in original[:limit]]
            lengths = {str(row['id']): row['report_text_lengths'] for row in initial if row['report_text_lengths']}
            if kind == 'tasks':
                latest = next((row for row in original if row['kind'] == 'POLL_RESTORE'), None)
                if latest:
                    preview = self._row(kind, latest, 512)
                    if preview['report_text_lengths']: lengths[str(latest['id'])] = preview['report_text_lengths']
            more = len(original) > limit
            expected_controls[kind] = dict(limit=limit, more=more, text_previews=lengths)
            control = catalog.get(kind)
            if control is not None:
                require(set(control) == {'limit', 'next', 'text_previews'} and control['limit'] == limit
                    and same(control['text_previews'], lengths) and (control['next'] is not None) == more, 'HISTORY_CONTROL_MISMATCH')
            else: require(not more and not lengths, 'HISTORY_CONTROL_MISMATCH')
            first = records.page(self.connection, self.current, self.wave, kind, limit=limit)
            actual = jsonable_encoder([vars(row) for row in first['items']])
            require(same(actual, [self._row(kind, row, 2048) for row in original[:limit]]), 'HISTORY_METADATA_MISMATCH')
            cursor = control['next'] if control else None
            if cursor is not None:
                expected_position = dict(id=original[limit-1]['id'])
                if kind in TEMPORAL:
                    expected_position['at'] = (_date(original[limit-1]['started_at']) or EPOCH).isoformat()
                position = pages.resume(cursor, pages.fingerprint(self.connection, self.current, self.wave, kind), tokens.signing_key(self.connection))
                require(same(position, expected_position), 'HISTORY_CURSOR_MISMATCH')
            offset = limit
            while cursor is not None:
                self.check()
                page = pages.continuation(self.connection, self.current, self.wave, kind, cursor, limit=50)
                self.checked_pages += 1
                rows = original[offset:offset+50]
                require(same(jsonable_encoder(page['items']), [self._row(kind, row, 2048) for row in rows]), 'HISTORY_METADATA_MISMATCH')
                offset += len(rows)
                require((page['next'] is None) == (offset == len(original)), 'HISTORY_CURSOR_MISMATCH')
                cursor = page['next']
            require(min(offset, len(original)) == len(original), 'HISTORY_COVERAGE_MISMATCH')
            for row in original:
                self.checked_rows += 1
                for field in FIELDS[kind]:
                    if isinstance(row[field], str) and field not in FIXED_TEXT and len(row[field]) > 512:
                        self.text(kind, row['id'], field, row[field])
        reason = self.original['restore_reapproval']['reason']
        if isinstance(reason, str) and len(reason) > 512:
            expected_controls['waves'] = dict(limit=1, more=False,
                text_previews={str(self.wave): dict(restore_reapproval_reason=dict(truncated=True, preview_chars=512))})
            require(same(catalog.get('waves'), dict(limit=1, next=None, text_previews=expected_controls['waves']['text_previews'])), 'HISTORY_CONTROL_MISMATCH')
            self.text('waves', self.wave, 'restore_reapproval_reason', reason)
        else: require('waves' not in catalog, 'HISTORY_CONTROL_MISMATCH')
        needed = any(value['more'] or value['text_previews'] for value in expected_controls.values())
        require(bool(catalog) == needed and (not needed or set(catalog) == set(expected_controls)), 'HISTORY_CONTROL_MISMATCH')

    def diagnostic(self, reference, actual, attempt):
        from app import console_batch_report as pages
        if reference is None:
            require(actual is None, 'BATCH_DIAGNOSIS_MISMATCH'); return
        require(isinstance(actual, dict), 'BATCH_DIAGNOSIS_MISMATCH')
        pagination = actual.get('reason_pagination')
        require(isinstance(pagination, dict) and pagination.get('attempt_id') == attempt
            and type(pagination.get('limit')) is int and 1 <= pagination['limit'] <= 100, 'BATCH_CONTROL_MISMATCH')
        plain = {name: value for name, value in actual.items() if name not in {'reasons', 'reason_pagination'}}
        require(same(plain, {name: value for name, value in reference.items() if name != 'reasons'}), 'BATCH_DIAGNOSIS_MISMATCH')
        reasons, expected = actual['reasons'], reference['reasons']
        require(same(reasons, expected[:pagination['limit']]), 'BATCH_REASON_MISMATCH')
        offset, cursor = len(reasons), pagination.get('next')
        require(pagination.get('complete') is (offset == len(expected)) and (cursor is None) == (offset == len(expected)), 'BATCH_CONTROL_MISMATCH')
        while cursor is not None:
            self.check()
            page = pages.continuation(self.connection, self.current, attempt, cursor, limit=50)
            self.checked_pages += 1
            selected = expected[offset:offset+50]
            require(same(page['attempt_id'], attempt) and same(page['items'], selected), 'BATCH_REASON_MISMATCH')
            offset += len(selected)
            require((page['next'] is None) == (offset == len(expected)), 'BATCH_CONTROL_MISMATCH')
            cursor = page['next']

    def diagnostics(self):
        from app import console_batch_diagnostics as reader
        references = self.original['restore_attempts']
        visible = {attempt['id']: attempt for attempt in self.candidate['restore_attempts']}
        for attempt in references:
            self.check()
            if attempt['id'] in visible: actual = visible[attempt['id']]['diagnosis']
            elif attempt['diagnosis'] is None:
                # There is no completion evidence to compare; the complete
                # original/derived metadata already proves manifest absence.
                # Do not require a Batch producer for a non-Batch history.
                continue
            else: actual = reader.read(self.connection, self.current, self.wave, attempt['id'], require_fresh=True)['diagnosis']
            self.diagnostic(attempt['diagnosis'], actual, attempt['id'])

    def initial(self):
        expected = deepcopy(self.original)
        expected['tasks'] = expected['tasks'][-10:]
        for task in expected['tasks']:
            if isinstance(task['error'], str): task['error'] = task['error'][:512]
        expected['restore_attempts'] = expected['restore_attempts'][:2]
        for attempt in expected['restore_attempts']:
            for field in ('manifest_key', 'report_manifest_key', 'failure_summary'):
                if isinstance(attempt[field], str): attempt[field] = attempt[field][:512]
            if attempt['diagnosis'] is not None: attempt['diagnosis']['reasons'] = attempt['diagnosis']['reasons'][:2]
        for field in ('error',):
            if isinstance(expected['polling'][field], str): expected['polling'][field] = expected['polling'][field][:512]
        reason = expected['restore_reapproval']['reason']
        if isinstance(reason, str): expected['restore_reapproval']['reason'] = reason[:512]
        diagnosis = expected['restore_diagnosis']
        if diagnosis is not None:
            diagnosis['reasons'] = diagnosis['reasons'][:2]
            if expected['restore_reapproval']['required']:
                for item in diagnosis['reasons']:
                    if isinstance(item.get('message'), str): item['message'] = item['message'][:512]
            elif self.original['restore_attempts'] and not self.original['restore_attempts'][0]['report_manifest_key']:
                if isinstance(diagnosis.get('summary'), str): diagnosis['summary'] = diagnosis['summary'][:512]
        lane = expected['continuous_lane']
        for key, kind, fields in (('segments', 'transfer_lane_segments', ('entry_reason', 'exit_reason')),
                ('dispatch_batches', 'transfer_dispatch_batches', ('reason',))):
            lane[key] = lane[key][-10:]
            for row in lane[key]:
                for field in fields:
                    if isinstance(row[field], str): row[field] = row[field][:512]
            lane[key+'_returned'] = len(lane[key])
            lane[key+'_truncated'] = len(self.records[kind]) > len(lane[key])
        actual = deepcopy(self.candidate)
        for name in ('history_pages', 'object_sample', 'frame_policy', 'data_as_of', 'failure_pages', 'report_publication', 'read_model'):
            actual.pop(name, None)
        for attempt in actual['restore_attempts']:
            if attempt['diagnosis'] is not None: attempt['diagnosis'].pop('reason_pagination', None)
        if actual['restore_diagnosis'] is not None: actual['restore_diagnosis'].pop('reason_pagination', None)
        expected.pop('transfer_failure_evidence'); actual.pop('transfer_failure_evidence')
        require(same(actual, expected), 'REPORT_BODY_MISMATCH')

    def compare(self):
        from app import console_current_failure_reference as failures
        self.check()
        require(same(self.candidate.get('frame_policy'), dict(protocol=1, text_preview_chars=512, history_limits=LIMITS,
            reason_limit=2, failure_limit=5)), 'REPORT_POLICY_MISMATCH')
        stamp, point, page = (self.candidate.get(name) for name in ('report_publication', 'data_as_of', 'failure_pages'))
        require(isinstance(stamp, dict) and isinstance(point, dict) and isinstance(page, dict)
            and same(point, dict(root_generation=stamp['root_generation'], source_version=stamp['source_version'], sampled_at=stamp['sampled_at']))
            and page.get('generation') == stamp['data_generation'] and page.get('source_version') == stamp['source_version']
            and page.get('sampled_at') == stamp['sampled_at'], 'REPORT_POINT_MISMATCH')
        self.initial()
        self.histories()
        self.diagnostics()
        sample = dict(items=self.objects, total=self.original['objects'], limit=20, offset=0,
            order='OBJECT_ID_ASC', reference='APPLIED_REPORT_SAMPLE')
        require(same(self.candidate.get('object_sample'), sample), 'OBJECT_SAMPLE_MISMATCH')
        failures.compare(self, self.original['transfer_failure_evidence'])
        self.check()
        return dict(matches=True, checked_rows=self.checked_rows, checked_pages=self.checked_pages,
            checked_files=self.checked_files, checked_text_chunks=self.checked_text_chunks, reason_codes=[])
