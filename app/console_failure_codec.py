"""Complete canonical grouping identity plus an explicitly partial UI preview.

Caller must admit original input before JSON decoding. Never group by the
preview or discard unknown evidence fields from the complete artifact.
"""

import hashlib
from itertools import chain
import json
import math

from app.console_wave_report_details import evidence_for_item

VERSION = 1
MAX_PACKET = 65536
MAX_PREVIEW_BYTES = 16384
MAX_PREVIEW_NODES = 256
MAX_DEPTH = 16
MAX_MEMBERS = 64
MAX_STRING = 1024
MAX_MARKERS = 32
PRIORITY = ('message', 'aws', 'operation', 'http_status', 'error_code', 'provider_message',
    'request_id', 'source_bucket', 'object_key_sha256', 'at', 'attempt')


def dumps(value):
    # Same canonical signature as the legacy grouping for valid JSON. Default
    # separators/ASCII escaping matter; changing them changes the group key.
    return json.dumps(value, sort_keys=True, default=str, allow_nan=False)


class Preview:
    def __init__(self, check):
        self.check = check
        self.bytes, self.nodes = MAX_PREVIEW_BYTES, MAX_PREVIEW_NODES
        self.markers, self.omitted = [], False

    def mark(self, path, reason):
        if len(self.markers) == MAX_MARKERS:
            self.omitted = True
            return
        # A long/unusual member path must not turn diagnostic metadata into
        # another unbounded blob. The full JSON still contains that member.
        shown = list(path) if len(dumps(list(path))) <= 512 else []
        self.markers.append(dict(path=shown, reason=reason))

    def value(self, value, path=(), depth=0):
        self.check()
        if not self.nodes or self.bytes < 16 or depth > MAX_DEPTH:
            self.mark(path, 'PREVIEW_BUDGET'); self.bytes -= 4
            return None
        self.nodes -= 1
        if isinstance(value, str):
            low, high = 0, min(len(value), MAX_STRING)
            while low < high:
                middle = (low+high+1)//2
                if len(dumps(value[:middle])) <= self.bytes: low = middle
                else: high = middle-1
            result = value[:low]; self.bytes -= len(dumps(result))
            result.encode('utf-8')  # Do not publish an unpaired surrogate.
            if low < len(value): self.mark(path, 'TEXT_PREVIEW')
            return result
        if isinstance(value, dict):
            self.bytes -= 2
            result = {}
            names = chain((key for key in PRIORITY if key in value), (key for key in value if key not in PRIORITY))
            # Input is already admitted. Do not copy/sort its growing member
            # set just to choose at most 64 preview members.
            seen = 0
            for key in names:
                self.check()
                if len(result) >= MAX_MEMBERS or not self.nodes or self.bytes < 32:
                    self.mark(path, 'OBJECT_PREVIEW'); break
                if not isinstance(key, str) or len(key) > 128:
                    self.mark(path, 'MEMBER_NAME_PREVIEW'); continue
                key.encode('utf-8')
                cost = len(dumps(key))+2
                if cost+16 > self.bytes:
                    self.mark(path, 'OBJECT_PREVIEW'); break
                self.bytes -= cost
                result[key] = self.value(value[key], (*path, key), depth+1)
                seen += 1
            if seen < len(value) and not any(item['path'] == list(path) and item['reason'] == 'OBJECT_PREVIEW' for item in self.markers):
                self.mark(path, 'OBJECT_PREVIEW')
            return result
        if isinstance(value, list):
            self.bytes -= 2; result = []
            for position, item in enumerate(value):
                if position >= 10 or not self.nodes or self.bytes < 16:
                    self.mark(path, 'ARRAY_PREVIEW'); break
                self.bytes -= 1
                result.append(self.value(item, (*path, position), depth+1))
            return result
        if value is not None and type(value) not in (int, float, bool):
            raise ValueError('Invalid evidence scalar')
        if type(value) is float and not math.isfinite(value):
            raise ValueError('Non-finite evidence scalar')
        cost = len(dumps(value))
        if cost > self.bytes:
            self.mark(path, 'SCALAR_PREVIEW'); self.bytes -= 4
            return None
        self.bytes -= cost
        return value


def encode(item, *, check):
    if not callable(check): raise ValueError('Evidence encoding requires an admitted budget guard')
    check()
    evidence = evidence_for_item(item)
    canonical = dumps(evidence)
    signature = hashlib.sha256()
    for start in range(0, len(canonical), 8192):
        check(); signature.update(canonical[start:start+8192].encode('ascii'))
    check()
    preview = Preview(check)
    packet = dict(protocol=VERSION, evidence=preview.value(evidence), complete=False)
    packet.update(complete=not preview.markers and not preview.omitted, details=preview.markers,
        additional_details=preview.omitted)
    raw = dumps(packet)
    if len(raw) > MAX_PACKET: raise ValueError('Evidence preview exceeds its physical envelope')
    check()
    return dict(canonical=canonical, signature=signature.hexdigest(),
        preview=raw, canonical_bytes=len(canonical))
