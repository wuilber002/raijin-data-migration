"""Keep the HTML and its executable/styles from the same installed release."""
from html import escape, unescape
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
