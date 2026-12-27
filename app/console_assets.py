"""Keep the HTML and its executable/styles from the same installed release."""
from functools import lru_cache
from html import escape, unescape
import json
from pathlib import Path
import re
from urllib.parse import parse_qsl, urlencode


_ASSET = re.compile(
    r'''(?P<attribute><(?:script|link)\b[^>]*?\b(?:src|href)=)(?P<quote>["'])'''
    r'''(?P<path>/static/[^"'?#\s]+\.(?:js|css))(?P<query>\?[^"']*)?(?P=quote)''',
    re.IGNORECASE,
)


def version_console_assets(document: str, revision: str) -> str:
    """Replace manual/absent cache keys, keeping unrelated query parameters.

    Version every module, not only scripts injected by the auth layer. A fresh
    no-store HTML document otherwise can still execute a heuristically cached
    script from an earlier deployment, with an incompatible modal lifecycle.
    """
    def replace(match):
        query = parse_qsl(unescape((match['query'] or '')[1:]), keep_blank_values=True)
        query = [(key, value) for key, value in query if key != 'v']
        query.append(('v', revision))
        url = escape(match['path'] + '?' + urlencode(query), quote=True)
        return match['attribute'] + match['quote'] + url + match['quote']

    return _ASSET.sub(replace, document)


@lru_cache(maxsize=1)
def login_assets() -> str:
    """Keep pre-auth localization self-contained; no public console asset routes."""
    static = Path(__file__).parent / 'static'

    def read(name):
        return (static / name).read_text(encoding='utf-8')

    overlay = read('update-session.js')
    resources = {}
    for locale in ('en-US', 'pt-BR'):
        catalog = json.loads(read(f'locales/{locale}.json'))
        resources[locale] = {'translation': {
            key: value for key, value in catalog.items()
            if key.startswith(('login.', 'authError.', 'updateFlow.', 'updateCancel.')) or key in overlay
        }}
    data = json.dumps(resources, ensure_ascii=False).replace('<', r'\u003c')
    scripts = ('vendor/i18next-26.0.0.min.js', 'i18n.js', 'button-tooltips.js')
    return (f'<style>{read("button-tooltips.css")}</style>'
            f'<script type="application/json" id="login-locales">{data}</script>'
            + ''.join(f'<script>{read(name)}\n</script>' for name in scripts))
