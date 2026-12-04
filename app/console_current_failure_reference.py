"""Independent original-vs-published failure evidence comparison.

The legacy original grouping is the reference, never a producer codec/fold.
All groups, canonical bytes and unknown tails are checked. A partial preview
must be a truthful prefix/subset and declare its omissions explicitly.
"""

import hashlib
import json


def compare(owner, expected):
    from app import console_failure_pages as pages, console_failure_files as files
    from app import console_failure_artifacts as artifacts
    candidate, require = owner.candidate, owner.require
    info = candidate.get('failure_pages')
    require(isinstance(info, dict) and type(info.get('protocol')) is int and info['protocol'] == 2 and owner.same(info.get('wave_id'), owner.wave)
        and owner.same(info.get('group_count'), len(expected)) and owner.same(info.get('sample_size'), sum(item['objects'] for item in expected))
        and type(info.get('limit')) is int and info['limit'] == 5, 'FAILURE_SAMPLE_MISMATCH')
    actual, cursor, offset = candidate.get('transfer_failure_evidence'), info.get('next'), 0
    require(isinstance(actual, list) and len(actual) == min(5, len(expected)), 'FAILURE_SAMPLE_MISMATCH')
    while True:
        owner.check()
        for item in actual:
            require(offset < len(expected), 'FAILURE_GROUP_MISMATCH')
            reference = expected[offset]; offset += 1
            require(owner.same(item.get('objects'), reference['objects']) and owner.same(item.get('sample_queue_item_ids'), reference['sample_queue_item_ids'])
                and owner.same(item.get('representative_id'), reference['sample_queue_item_ids'][0]), 'FAILURE_GROUP_MISMATCH')
            canonical = json.dumps(reference['evidence'], sort_keys=True, default=str, allow_nan=False)
            signature = hashlib.sha256(canonical.encode('ascii')).hexdigest()
            require(item.get('signature') == signature, 'FAILURE_CANONICAL_MISMATCH')
            descriptor = item.get('evidence_file')
            require(isinstance(descriptor, dict) and descriptor.get('size_bytes') == str(len(canonical))
                and descriptor.get('filename') == f'wave-{owner.wave}-failure-{item["representative_id"]}.json'
                and descriptor.get('media_type') == 'application/json', 'FAILURE_FILE_MISMATCH')
            resource = files.prepare(owner.connection, owner.current, owner.wave, descriptor['cursor'])
            document = resource.document
            require(document['signature'] == signature and document['chars'] == len(canonical), 'FAILURE_CANONICAL_MISMATCH')
            # Same immutable parts as the streamed file, inside the reference
            # RR transaction. Do not open/rollback another SQLite connection.
            checksum, chars = artifacts.INITIAL_CHAIN, 0
            for ordinal in range(document['parts']):
                owner.check()
                body, digest = artifacts.part(owner.connection, document, ordinal)
                require(body == canonical[chars:chars+len(body)], 'FAILURE_CANONICAL_MISMATCH')
                chars += len(body); checksum = artifacts.chain(checksum, ordinal, body, digest)
            require(chars == len(canonical) and checksum == document['checksum'], 'FAILURE_CANONICAL_MISMATCH')
            _preview(owner, item, reference['evidence'])
            owner.checked_files += 1
        require((cursor is None) == (offset == len(expected)), 'FAILURE_CURSOR_MISMATCH')
        if cursor is None: break
        page = pages.continuation(owner.connection, owner.current, owner.wave, cursor, limit=10)
        owner.checked_pages += 1
        require(all(page[name] == info[name] for name in ('generation', 'source_version', 'sampled_at', 'group_count', 'sample_size')),
            'FAILURE_POINT_MISMATCH')
        actual, cursor = page['items'], page['next']
        require(bool(actual), 'FAILURE_CURSOR_MISMATCH')


def _preview(owner, item, original):
    require = owner.require
    require(type(item.get('complete')) is bool and type(item.get('additional_details')) is bool
        and isinstance(item.get('details'), list) and len(item['details']) <= 32, 'FAILURE_PREVIEW_MISMATCH')
    markers = item['details']
    allowed = {'PREVIEW_BUDGET', 'TEXT_PREVIEW', 'OBJECT_PREVIEW', 'MEMBER_NAME_PREVIEW', 'ARRAY_PREVIEW', 'SCALAR_PREVIEW'}
    require(all(isinstance(marker, dict) and set(marker) == {'path', 'reason'} and isinstance(marker['path'], list)
        and marker['reason'] in allowed for marker in markers), 'FAILURE_PREVIEW_MISMATCH')
    if item['complete']:
        require(not markers and not item['additional_details'] and json.dumps(item['evidence'], sort_keys=True, allow_nan=False)
            == json.dumps(original, sort_keys=True, allow_nan=False), 'FAILURE_PREVIEW_MISMATCH')
        return
    require(bool(markers) or item['additional_details'], 'FAILURE_PREVIEW_MISMATCH')
    def omitted(path, reasons):
        return item['additional_details'] or any(marker['reason'] in reasons and
            (marker['path'] == list(path) or not marker['path']) for marker in markers)
    def walk(preview, full, path=()):
        owner.check()
        if preview is None and full is not None:
            return omitted(path, {'PREVIEW_BUDGET', 'SCALAR_PREVIEW'})
        if type(preview) is not type(full): return False
        if isinstance(full, str):
            return full.startswith(preview) and (len(full) == len(preview) or omitted(path, {'TEXT_PREVIEW'}))
        if isinstance(full, dict):
            return set(preview) <= set(full) and (set(preview) == set(full) or omitted(path, {'OBJECT_PREVIEW', 'MEMBER_NAME_PREVIEW', 'PREVIEW_BUDGET'})) and all(
                walk(value, full[name], (*path, name)) for name, value in preview.items())
        if isinstance(full, list):
            return len(preview) <= len(full) and (len(preview) == len(full) or omitted(path, {'ARRAY_PREVIEW', 'PREVIEW_BUDGET'})) and all(
                walk(value, full[index], (*path, index)) for index, value in enumerate(preview))
        return preview == full
    require(walk(item.get('evidence'), original), 'FAILURE_PREVIEW_MISMATCH')
