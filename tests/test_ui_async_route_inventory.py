"""Keep the HTTP inventory reproducible without sending requests or reading data."""
from pathlib import Path

from fastapi.routing import APIRoute

from app import main


def route_inventory():
    entries = []
    for route in main.app.routes:
        if not isinstance(route, APIRoute) or not route.path.startswith('/api/'):
            continue
        params = {field.alias for field in route.dependant.query_params}
        managed = 'managed_read' in params
        for method in sorted(route.methods):
            if method not in ('GET', 'HEAD') and not managed:
                continue
            flags = ', '.join(sorted(params & {'managed_read', 'published_only'})) or '—'
            handler = f'{route.endpoint.__module__}.{route.endpoint.__name__}'
            entries.append(f'| `{method} {route.path}` | {flags} | `{handler}` |')
    return '\n'.join(sorted(entries))


def test_console_read_inventory_tracks_registered_api():
    path = Path(__file__).resolve().parents[1] / 'docs' / 'ui-async-routes.md'
    expected = path.read_text(encoding='utf-8').split('| --- | --- | --- |\n', 1)[1].strip()
    assert expected == route_inventory(), 'Revise o contrato e atualize docs/ui-async-routes.md'


if __name__ == '__main__':
    print(route_inventory())
