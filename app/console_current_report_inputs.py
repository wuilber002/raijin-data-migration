"""Original report inputs, only after explicit administrative byte admission.

No HTTP/Root caller. Size queries return numbers before original large Texts
cross the driver boundary. One repeatable-read transaction owns admission and
comparison; a fixed reference clock is inherited by the legacy serializer.
"""

import math
import time

from sqlalchemy import LargeBinary, String, func, select, text
from sqlalchemy.orm import Session, joinedload, load_only

DEFAULT_BYTES = 16*1024*1024
MAX_BYTES = 1024*1024*1024
MAX_SECONDS = 900
ROW_ALLOWANCE = 2048
FIELDS = {
    'tasks': ('kind', 'state', 'attempts', 'error'),
    'restore_attempts': ('job_id', 'aws_region', 'job_status', 'expected_objects', 'succeeded_objects',
        'failed_objects', 'manifest_key', 'report_manifest_key', 'batch_describe_requests',
        'completion_report_list_requests', 'completion_report_get_requests', 'failure_summary', 'created_at', 'completed_at'),
    'transfer_lane_segments': ('worker_slot', 'started_at', 'completed_at', 'bytes_transferred', 'object_count',
        'entry_reason', 'exit_reason', 'nearest_expiry_at'),
    'transfer_dispatch_batches': ('state', 'priority_band', 'priority_score', 'object_limit', 'byte_limit',
        'object_count', 'bytes_planned', 'worker_target', 'reason', 'preempted_batch_id', 'started_at', 'completed_at'),
}
WAVE_FIELDS = ('id', 'source_id', 'status', 'batch_job_id', 'batch_job_status', 'manifest_key', 'last_poll_at',
    'poll_count', 'availability_head_requests', 'availability_poll_elapsed_seconds', 'availability_throttle_retries',
    'last_availability_poll_objects', 'last_availability_poll_seconds', 'restore_reapproval_required',
    'restore_reapproval_reason', 'restore_reapproval_detected_at', 'created_at')


def options(wave, max_bytes, seconds):
    if type(wave) is not int or not 0 < wave < 2**63 or type(max_bytes) is not int or not 1 <= max_bytes <= MAX_BYTES:
        raise ValueError('An exact wave ID and a valid original-input byte admission are required')
    try: valid = type(seconds) in (int, float) and math.isfinite(seconds) and .01 <= seconds <= MAX_SECONDS
    except OverflowError: valid = False
    if not valid: raise ValueError('Report reference budget must be .01..900 seconds')


class Inputs:
    def __init__(self, connection, wave, *, max_bytes, deadline):
        self.connection, self.wave, self.max_bytes, self.deadline = connection, wave, max_bytes, deadline
        self.sizes = {}

    def check(self):
        from app import console_read_models as rm
        remaining = self.deadline-time.monotonic()
        if remaining <= 0: raise rm.ProjectionUnavailable('Orçamento da comparação encerrado; nenhuma leitura promovida.')
        return remaining

    def policy(self):
        from app import console_archive_normalize as admission
        if getattr(self, '_policy_ready', False):
            self.check(); return
        admission._policy(self.connection, self.check(), readonly=True)
        if self.connection.dialect.name == 'postgresql':
            self.connection.execute(text('SET LOCAL max_parallel_workers_per_gather=0'))
        self._policy_ready = True

    def size(self, column):
        value = func.octet_length(column) if self.connection.dialect.name == 'postgresql' else func.length(column.cast(LargeBinary))
        return func.coalesce(value, 0)

    def measure(self, name, query, columns):
        self.check()
        rows = query.subquery()
        lengths = [self.size(rows.c[column]) for column in columns]
        cost = ROW_ALLOWANCE+sum(lengths)
        count, size = self.connection.execute(select(func.count(), func.coalesce(func.sum(cost), 0)).select_from(rows)).one()
        self.sizes[name] = dict(rows=int(count), bytes=int(size))
        self.check()

    def admit(self):
        from app import main, console_read_models as rm
        self.policy()
        self.measure('waves', select(*(main.Wave.__table__.c[name] for name in WAVE_FIELDS)).where(main.Wave.id == self.wave),
            [name for name in WAVE_FIELDS if isinstance(main.Wave.__table__.c[name].type, String)])
        if not self.sizes['waves']['rows']: raise rm.ProjectionUnavailable('Wave original ausente; nenhuma comparação iniciada.')
        for name in FIELDS:
            table = main.Base.metadata.tables[name]
            self.measure(name, select(table).where(table.c.wave_id == self.wave),
                [column.name for column in table.c if isinstance(column.type, String)])
        queue = main.TransferQueueItem.__table__
        self.measure('failure_sample', select(queue.c.id, queue.c.priority_details_json, queue.c.decision_reason).where(
            queue.c.wave_id == self.wave, queue.c.state == 'FAILED').order_by(queue.c.id.desc()).limit(1000),
            ['priority_details_json', 'decision_reason'])
        result, obj, attempt = main.RestoreObjectResult.__table__, main.ObjectRecord.__table__, main.RestoreAttempt.__table__
        self.measure('batch_results', select(*result.c, obj.c.object_key.label('original_object_key'))
            .select_from(result.join(obj, obj.c.id == result.c.object_id).join(attempt, attempt.c.id == result.c.attempt_id))
            .where(attempt.c.wave_id == self.wave),
            [column.name for column in result.c if isinstance(column.type, String)]+['original_object_key'])
        self.measure('object_sample', select(obj.c.object_key, obj.c.etag, obj.c.storage_class).where(obj.c.wave_id == self.wave)
            .order_by(obj.c.id).limit(20), ['object_key', 'etag', 'storage_class'])
        # Even invalid/unrecognized states may have high cardinality. Admit
        # the legacy GROUP BY result before materializing its Python mapping.
        self.measure('object_states', select(obj.c.state).where(obj.c.wave_id == self.wave).group_by(obj.c.state), ['state'])
        total = sum(item['bytes'] for item in self.sizes.values())
        self.admitted = total <= self.max_bytes
        return dict(admitted=self.admitted, input_bytes=total, max_bytes=self.max_bytes, categories=self.sizes)

    def originals(self, at):
        from app import main, console_read_panels as panels
        from fastapi.encoders import jsonable_encoder
        if not getattr(self, 'admitted', False): raise RuntimeError('Original inputs must be admitted before loading any Text')
        self.check()
        # Avoid loading unrelated Wave/Source Texts, connection configuration
        # or credentials through an ORM relationship of the legacy reference.
        session = Session(bind=self.connection, autoflush=False, join_transaction_mode='rollback_only')
        session.info['console_projection_validation'] = True
        try:
            wave = session.scalar(select(main.Wave).where(main.Wave.id == self.wave).options(
                load_only(*(getattr(main.Wave, name) for name in WAVE_FIELDS), raiseload=True),
                joinedload(main.Wave.source).load_only(main.Source.id, main.Source.discovery_completed_at, raiseload=True)))
            with panels.at_time(at):
                body = jsonable_encoder(main._calculate_wave_report(self.wave, session))
            rows = {}
            for name, fields in FIELDS.items():
                self.check()
                table = main.Base.metadata.tables[name]
                rows[name] = [dict(row) for row in self.connection.execute(select(table.c.id, table.c.wave_id,
                    *(table.c[field] for field in fields)).where(table.c.wave_id == self.wave)).mappings()]
            # The fixed numeric-ID sample is a separate contract from the
            # legacy key-ordered objects endpoint. Neither is its own oracle.
            objects = [dict(row) for row in self.connection.execute(select(main.ObjectRecord.id,
                main.ObjectRecord.object_key.label('key'), main.ObjectRecord.size_bytes, main.ObjectRecord.state,
                main.ObjectRecord.etag, main.ObjectRecord.storage_class).where(main.ObjectRecord.wave_id == self.wave)
                .order_by(main.ObjectRecord.id).limit(20)).mappings()]
            self.check()
            return body, jsonable_encoder(rows), objects, wave
        finally:
            session.close()
