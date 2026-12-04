"""Observe complete published wave reports for a Root generation comparison.

This private writer-side observation is deliberately not a reader/rollout
registration. Each real parent must match its own publication clock before
its derived skeleton is composed at the common comparison clock. No snapshot
is rewritten or re-dated to manufacture equality. Physical cursor identities
are removed only after their signatures and exact local points are proved.
"""

from copy import deepcopy
import json
import time

from fastapi.encoders import jsonable_encoder
from sqlalchemy import func, select, true

from app import console_current_report_reference as reference
from app import console_wave_report_frame as policy


def _require(condition, code):
    if not condition:
        raise reference.Mismatch(code)


def _check(connection, current):
    from app import console_wave_report_frames as frames
    frames._check(connection, current)


def _tick(connection):
    """Per-row CPU deadline, without an ownership SELECT for every group."""
    from app import console_read_models as rm
    budget = connection.info.get('console_projection_budget')
    if not budget or budget[0] is not connection.get_transaction():
        raise RuntimeError('Report observation requires the admitted Root transaction')
    if time.monotonic() >= budget[1]:
        raise rm.ProjectionUnavailable('Orçamento da comparação do relatório encerrado.')


def _skeleton(connection, current, wave, stamp):
    from app import main, console_read_models as rm, console_read_panels as panels
    _check(connection, current)
    with panels.building(connection, current['tenant_id']) as view, panels.at_time(stamp):
        value = jsonable_encoder(main._calculate_wave_report(wave, view.session, _frame_policy=policy.ROOT))
    _require(value.get('frame_policy') == policy.description() and value.get('transfer_failure_evidence') == []
        and len(rm.dumps(value)) <= policy.MAX_SKELETON, 'REPORT_SKELETON_ENVELOPE')
    return value


def _current_cursors(connection, current, wave, body):
    """Only known protocol paths, never recursively rewrite business strings."""
    from app import console_report_history_pages as histories, console_report_page_tokens as tokens
    key = tokens.signing_key(connection)
    for kind, page in body.get('history_pages', {}).items():
        if page['next'] is not None:
            page['next'] = histories.resume(page['next'], histories.fingerprint(connection, current, wave, kind), key)
    diagnoses = [body['restore_diagnosis']]
    diagnoses.extend(item['diagnosis'] for item in body['restore_attempts'])
    for diagnosis in diagnoses:
        if diagnosis is None or 'reason_pagination' not in diagnosis:
            continue
        page = diagnosis['reason_pagination']
        if page['next'] is not None:
            page['next'] = tokens.resume(page['next'], tokens.fingerprint(connection, current, page['attempt_id']), key=key)
    return body


def _catalog_query(dialect, tenant, generation):
    """The PG LIMIT inside LATERAL prevents a global-document hash scan."""
    from app import console_failure_groups as groups, console_failure_artifacts as artifacts
    if dialect not in {'postgresql', 'sqlite'}:
        raise ValueError('Unsupported report observation database')
    table, docs = groups.groups, artifacts.documents
    fields = [func.substr(column, 1, 129).label(column.name) if column.name == 'sample_json'
        else column for column in table.c]
    columns = [column for column in docs.c if column.name not in {'preview_json', 'stamp_json'}]
    stamp = func.substr(docs.c.stamp_json, 1, 1025).label('stamp_json')
    if dialect == 'postgresql':
        document = select(*columns, stamp).where(docs.c.artifact_id == table.c.artifact_id).limit(1).lateral('document')
        join = table.outerjoin(document, true())
        selected = [column.label('doc_'+column.name) for column in document.c]
    else:
        # SQLite's indexed nested-loop join does not build a hash of the
        # unbounded global canonical catalog and has no LATERAL syntax.
        join = table.outerjoin(docs, docs.c.artifact_id == table.c.artifact_id)
        selected = [column.label('doc_'+column.name) for column in columns]+[stamp.label('doc_stamp_json')]
    return select(*fields, *selected).select_from(join).where(table.c.tenant_id == tenant,
        table.c.generation == generation).order_by(table.c.first_id.desc(), table.c.signature.desc()).limit(groups.SAMPLE_SIZE+1)


def _groups(connection, current, wave, body):
    """All <=1000 groups and immutable file bindings, not just five previews.

    One index-bounded metadata join, no provider Text/fragment reads and no
    per-group preview query. The immutable global document identity proves
    that both namespaces refer to the same complete file, not copied bytes.
    """
    from app import console_failure_groups as groups, console_failure_artifacts as artifacts
    from app import console_failure_pages as pages, console_read_models as rm
    _check(connection, current)
    info = body['failure_pages']
    point = dict(v=pages.VERSION, tenant=current['tenant_id'], root=current['generation'], wave=wave,
        source=body['report_publication']['source_id'], frame=info['generation'], version=info['source_version'],
        at=info['sampled_at'], sample_size=info['sample_size'], group_count=info['group_count'])
    # Prove even an empty parent. No arbitrary naked generation is accepted.
    pages.prove(connection, current, wave, pages._validate(dict(point, kind='groups', position=1)))
    rows = list(connection.execute(_catalog_query(connection.dialect.name, current['tenant_id'], info['generation'])).mappings())
    _require(len(rows) == info['group_count'] <= info['sample_size'] <= groups.SAMPLE_SIZE, 'REPORT_GROUP_COVERAGE')
    result, objects, previous = [], 0, 2**63
    for row in rows:
        _tick(connection)
        _require(isinstance(row['sample_json'], str) and len(row['sample_json']) <= 128, 'REPORT_GROUP_SAMPLE')
        sample = json.loads(row['sample_json'])
        _require(type(row['first_id']) is int and 0 < row['first_id'] < previous
            and type(row['objects']) is int and 0 < row['objects'] <= groups.SAMPLE_SIZE
            and isinstance(sample, list) and len(sample) == min(5, row['objects']) and sample[0] == row['first_id']
            and all(type(identity) is int and 0 < identity < 2**63 for identity in sample)
            and all(a > b for a, b in zip(sample, sample[1:])), 'REPORT_GROUP_METADATA')
        doc = {name[4:]: item for name, item in row.items() if name.startswith('doc_')}
        doc = artifacts.decode_pinned_document(doc, row['artifact_id'], row['first_id'], row['signature'],
            wave_id=wave, source_id=point['source'])
        result.append(dict(signature=row['signature'], first_id=row['first_id'], artifact_id=row['artifact_id'],
            objects=row['objects'], sample=sample, document=doc))
        previous, objects = row['first_id'], objects+row['objects']
    _require(objects == info['sample_size'], 'REPORT_GROUP_TOTAL')
    signing = pages.key(connection)
    for item in body['transfer_failure_evidence']:
        file = item['evidence_file']
        value = pages.resume(file['cursor'], signing)
        _require({name: value[name] for name in pages.ANCHOR} == point and value['kind'] == 'file'
            and value['position'] == [item['representative_id'], item['artifact_id'], item['signature']], 'REPORT_FAILURE_FILE_POINT')
    if info['next'] is not None:
        value = pages.resume(info['next'], signing)
        _require({name: value[name] for name in pages.ANCHOR} == point and value['kind'] == 'groups'
            and len(rows) > policy.FAILURE_LIMIT and value['position'] == rows[policy.FAILURE_LIMIT-1]['first_id'],
            'REPORT_FAILURE_CURSOR_POINT')
    else:
        _require(len(rows) <= policy.FAILURE_LIMIT, 'REPORT_FAILURE_CURSOR_MISSING')
    # Compare actual published previews and signed file descriptors to the
    # complete catalog's first page, not to another copy of the parent body.
    head = dict(generation=info['generation'], source_id=point['source'], source_version=point['version'],
        sampled_at=point['at'], sample_size=point['sample_size'], group_count=point['group_count'])
    page = groups._page_at(connection, current, wave, head, limit=policy.FAILURE_LIMIT)
    pages.decorate(point, page, signing)
    _require(reference.same(jsonable_encoder(page['items']), body['transfer_failure_evidence'],
        normalize_timestamps=False), 'REPORT_FAILURE_PREVIEW')
    expected_page = jsonable_encoder({name: item for name, item in page.items() if name != 'items'})
    expected_page.update(sampled_at=rm.facts.timestamp(page['sampled_at']).isoformat(), limit=policy.FAILURE_LIMIT)
    _require(reference.same(info, expected_page), 'REPORT_FAILURE_PAGE')
    _check(connection, current)
    return result


def _saved(connection, current, wave, body):
    from app import console_archive_report as report, console_archive_reads as reads, console_archive_pages as pages
    from app import console_read_panels as panels
    with panels.building(connection, current['tenant_id']) as view:
        expected = jsonable_encoder(report.compose(view, wave))
    published = {name: item for name, item in body.items() if name not in {'report_publication', 'read_model'}}
    _require(reference.same(published, expected, normalize_timestamps=False), 'REPORT_SAVED_PUBLICATION')
    # Verify every signed preview/file control before normalizing its local
    # index generation. Full metadata-tree equality is the shared V3 proof.
    info = expected['archive_pages']
    with reads.View(connection, current, wave) as view:
        # Preserve all canonical bindings, including manifest_csv (which
        # has no structural index nodes). Equal previews/sizes alone cannot
        # prove that two file links deliver the same complete artifact.
        canonical_bundle = deepcopy(view.bundle)
        signer = pages.Signer(view)
        for collection in ('collections', 'texts', 'files'):
            for item in info[collection]:
                _tick(connection)
                value = signer.resume(item['cursor'])
                item['cursor'] = {name: value[name] for name in ('kind', 'field', 'node', 'after', 'seen')}
        signer.finish()
    for name in ('generation', 'source_version', 'computed_at'):
        del info[name]
    _check(connection, current)
    return dict(kind='SAVED', report=expected, canonical_bundle=canonical_bundle)


def observe(connection, current, wave, stamp):
    """Read-only, admitted Root observation; never store/re-date a parent.

    Immutable full-file equality relies on shared canonical artifacts, while
    full mutable histories/Batch/index tails have their separate durable
    per-key proofs. The generation coordinator must fence those proofs too.
    """
    from app import console_wave_report_publication as publication
    _check(connection, current)
    signing = dict(publication._key(connection))
    snapshot = dict(publication._metadata(connection, current, wave))
    body = publication.payload(connection, current, wave)
    if body['report_publication']['kind'] == 'SAVED':
        result = _saved(connection, current, wave, body)
    else:
        own = _skeleton(connection, current, wave, body['report_publication']['sampled_at'])
        actual = {name: deepcopy(item) for name, item in body.items()
            if name not in {'report_publication', 'read_model', 'data_as_of', 'failure_pages'}}
        actual['transfer_failure_evidence'] = []
        _require(reference.same(actual, own), 'REPORT_CURRENT_PUBLICATION')
        groups = _groups(connection, current, wave, body)
        common = own if stamp == body['report_publication']['sampled_at'] else _skeleton(connection, current, wave, stamp)
        common = _current_cursors(connection, current, wave, common)
        result = dict(kind='CURRENT', report=common, failure_groups=groups)
    _require(signing == dict(publication._key(connection))
        and snapshot == dict(publication._metadata(connection, current, wave)), 'REPORT_OBSERVATION_POINT_CHANGED')
    _check(connection, current)
    return result
