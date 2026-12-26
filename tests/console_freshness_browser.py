"""Load the shared presentation layer in isolated console browser fixtures."""
import json
from pathlib import Path


def install_freshness(page):
    catalogs = {locale: json.loads(Path(f'app/static/locales/{locale}.json').read_text())
                for locale in ('en-US', 'pt-BR')}
    page.evaluate(r"""catalogs => {
      window.raijinLocale ??= () => 'pt-BR';
      window.t ??= (key, values={}) => (catalogs[raijinLocale()][key] || key)
        .replace(/{{(\w+)}}/g, (_, name) => values[name] ?? '');
    }""", catalogs)
    page.add_script_tag(path='app/static/console-freshness.js')
