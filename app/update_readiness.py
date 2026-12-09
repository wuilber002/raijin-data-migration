"""Small, read-only readiness proofs shared with the host launcher (stdlib only)."""
from datetime import datetime, timezone
import json
from pathlib import Path

COMPONENTS = ('raikou-shin', 'raikou-sei', 'raikou-ko', 'raikou-kai', 'raiju', 'raikou-kei')
NATIVE_EXPORT_COMPONENT = 'console-detailed-export'


def heartbeat_components(native_required='0'):
    """Host opt-in adds a liveness gate, not another maintenance executor."""
    if native_required not in ('0','1'):
        raise ValueError('Invalid optional exporter requirement')
    return COMPONENTS + ((NATIVE_EXPORT_COMPONENT,) if native_required=='1' else ())


def heartbeat_ready(path, component, revision, *, now=None):
    try:
        with Path(path).open(encoding='utf-8') as source:
            body = source.read(4097)
        if len(body) > 4096:
            return False
        value = json.loads(body)
        stamp = datetime.fromisoformat(value['updated_at'].replace('Z', '+00:00'))
        age = ((now or datetime.now(timezone.utc)) - stamp).total_seconds()
        return (value.get('component') == component and value.get('state') == 'READY'
                and value.get('revision') == revision and -5 <= age <= 30)
    except (OSError, ValueError, TypeError, KeyError, AttributeError):
        return False
