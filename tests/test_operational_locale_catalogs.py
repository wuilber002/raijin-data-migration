"""Operational catalog keys must ship together with matching placeholders."""

import json
import re
from pathlib import Path


def test_operational_catalogs_have_matching_keys_and_interpolation():
    root = Path(__file__).resolve().parents[1] / 'app/static/locales'
    prefixes = ('activeOperations.', 'backupSettings.', 'maintenanceUI.', 'incrementalConfig.',
                'expressPrep.', 'expressDispatch.', 'awsAuth.', 'regionalMaintenance.', 'pipelinePrefix.', 'expressImport.',
                'notificationCenter.', 'notice.', 'ticker.', 'topAlerts.', 'updateCancel.', 'updateFlow.', 'queuedRestore.', 'transferLane.',
                'diagnosticsPage.', 'awsRegionCatalog.', 'migrationCost.', 'awsPricing.', 'awsConnectionAction.',
                'awsLocalConfig.', 'awsTemplate.', 'awsSecret.', 'migrationDiscovery.', 'rediscoveryReview.',
                'migrationSourceControl.', 'timelineControl.', 'migrationPipelineHistory.', 'migrationInventory.',
                'migrationSource.')

    def read(locale):
        pairs = json.loads((root / f'{locale}.json').read_text(), object_pairs_hook=list)
        result = {}
        for key, value in pairs:
            if key.startswith(prefixes):
                assert key not in result, (locale, key)
                assert isinstance(value, str) and value.strip(), (locale, key)
                result[key] = set(re.findall(r'{{\s*(\w+)\s*}}', value))
        return result

    english = read('en-US')
    portuguese = read('pt-BR')
    assert all(any(key.startswith(prefix) for key in english) for prefix in prefixes)
    assert english == portuguese


def test_fixed_shell_notices_are_in_both_catalogs():
    root = Path(__file__).resolve().parents[1] / 'app/static'
    messages = {match[2] for match in re.finditer(
        r"""\bsay\(\s*(['"])([^'"\\\n]+)\1\s*[,)]""", (root/'index.html').read_text())}
    assert 'Selecione um arquivo de URIs S3.' in messages
    for locale in ('en-US', 'pt-BR'):
        catalog = json.loads((root/f'locales/{locale}.json').read_text())
        assert not messages.difference(catalog), locale
