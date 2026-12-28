"""Operational catalog keys must ship together with matching placeholders."""

import json
import re
from pathlib import Path


def test_operational_catalogs_have_matching_keys_and_interpolation():
    root = Path(__file__).resolve().parents[1] / 'app/static/locales'
    prefixes = ('restoreCertificationUI.', 'permissionBatchUI.', 'permissionProbeUI.', 'migrationPermission.', 'projectSummaryUI.', 'projectWaveUI.', 'transferDrain.', 'freshness.', 'restoreMonitor.', 'restoreEvidenceResume.', 'restoreObservation.', 'waveReportStatusUI.', 'waveTimelineUI.', 'migrationWaveTimeline.', 'restoreReasonPages.', 'restoreDiagnosisUI.', 'waveOperationalSummary.', 'waveReportMetadata.', 'waveFailureEvidence.', 'waveFailurePages.', 's3TierChart.', 'waveActionMenu.', 'migrationWaveControl.', 'waveReprocess.', 'operationalCard.', 'deepAuditProgress.', 'deepAuditQueue.', 'migrationImportFile.', 'migrationImportPreview.', 'migrationImportSubmission.', 'migrationSourcePrefixes.', 'migrationSourceControl.', 'migrationSourceProject.', 'activeOperations.', 'backupSettings.', 'maintenanceUI.', 'incrementalConfig.',
                'expressPrep.', 'expressDispatch.', 'awsAuth.', 'regionalMaintenance.', 'pipelinePrefix.', 'expressImport.',
                'notificationCenter.', 'notice.', 'ticker.', 'topAlerts.', 'updateCancel.', 'updateFlow.', 'queuedRestore.', 'transferLane.',
                'diagnosticsPage.', 'awsRegionCatalog.', 'migrationCost.', 'awsPricing.', 'awsConnectionAction.',
                'awsLocalConfig.', 'awsTemplate.', 'awsSecret.', 'migrationDiscovery.', 'rediscoveryReview.',
                'migrationSourceControl.', 'timelineControl.', 'migrationPipelineHistory.', 'migrationInventory.',
                'migrationSource.', 'durableQueue.', 'csvExport.', 'executiveCsv.', 'executiveAutomation.',
                'reportConfig.', 'consoleReadProgress.', 'migrationProjectAction.')

    prefixes = ('permissionReportTable.', 'certificationNavigation.') + prefixes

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


def test_restore_certification_translates_current_backend_refusals():
    import ast
    root=Path(__file__).resolve().parents[1]/'app'
    tree=ast.parse((root/'main.py').read_text())
    messages=set()
    for function in tree.body:
        if not isinstance(function,(ast.FunctionDef,ast.AsyncFunctionDef)) or function.name not in {
            'start_restore_permission_test','migration_project_or_404','require_source_region_alignment'}:
            continue
        for node in ast.walk(function):
            if isinstance(node,ast.Call) and isinstance(node.func,ast.Name) and node.func.id=='HTTPException':
                for keyword in node.keywords:
                    if keyword.arg=='detail' and isinstance(keyword.value,ast.Constant) and isinstance(keyword.value.value,str):
                        messages.add(keyword.value.value)
    source=(root/'static/index.html').read_text()
    start=source.index('    function restoreCertificationFailure(')
    mapping=source[start:source.index('    function restoreCertificationPrompt(',start)]
    keys=dict(re.findall(r"\['([^']+)','([^']+)'\]",mapping))
    assert len(messages)>=9 and messages<=keys.keys()
    for locale in ('en-US','pt-BR'):
        catalog=json.loads((root/f'static/locales/{locale}.json').read_text())
        assert {'restoreCertificationUI.'+key for key in keys.values()}<=catalog.keys()


def test_signed_failure_pages_translate_current_backend_refusals():
    root = Path(__file__).resolve().parents[1] / 'app'
    backend = (root / 'console_failure_pages.py').read_text()
    messages = set(re.findall(r"raise (?:PageChanged|rm\.ProjectionUnavailable)\('([^']+)'\)", backend))
    api = (root / 'main.py').read_text()
    route = api[api.index("@app.get('/api/waves/{wave_id}/report/failures/page')"):
                api.index("@app.get('/api/waves/{wave_id}/report/failures/file')")]
    messages.update(re.findall(r"detail='([^']+)'", route))
    source = (root / 'static/wave-report-failure-pages.js').read_text()
    mapping = source[source.index('const backendKeys = new Map(['):source.index('const copy =')]
    keys = dict(re.findall(r"\['([^']+)','([^']+)'\]", mapping))
    assert len(messages) >= 9
    assert messages <= keys.keys()
    for locale in ('en-US', 'pt-BR'):
        catalog = json.loads((root / f'static/locales/{locale}.json').read_text())
        assert {'waveFailurePages.backend.'+key for key in keys.values()} <= catalog.keys()


def test_report_configuration_translates_worker_failures():
    root = Path(__file__).resolve().parents[1] / 'app'
    codes = set(re.findall(r"""['"](REPORT_[A-Z_]+)['"]""", (root / 'executive_report_worker.py').read_text()))
    assert 'REPORT_SNAPSHOT_INVALID' in codes
    for locale in ('en-US', 'pt-BR'):
        catalog = json.loads((root / 'static/locales' / f'{locale}.json').read_text())
        assert not {code for code in codes if 'reportConfig.' + code not in catalog}


def test_durable_queue_translates_all_backend_wait_reasons():
    root = Path(__file__).resolve().parents[1] / 'app'
    api = (root / 'main.py').read_text()
    endpoint = api[api.index('def list_tasks('):api.index('def task_details(')]
    reasons = {text for line in endpoint.splitlines() if line.strip().startswith('wait_reason =')
               for text in re.findall(r'"([^"]+)"', line)}
    assert len(reasons) >= 10
    for locale in ('en-US', 'pt-BR'):
        catalog = json.loads((root / f'static/locales/{locale}.json').read_text())
        for reason in reasons:
            assert catalog[reason] and (catalog[reason] == reason) == (locale == 'pt-BR')


def test_fixed_shell_notices_are_in_both_catalogs():
    root = Path(__file__).resolve().parents[1] / 'app/static'
    messages = {match[2] for match in re.finditer(
        r"""\bsay\(\s*(['"])([^'"\\\n]+)\1\s*[,)]""", (root/'index.html').read_text())}
    assert 'Selecione um arquivo de URIs S3.' in messages
    for locale in ('en-US', 'pt-BR'):
        catalog = json.loads((root/f'locales/{locale}.json').read_text())
        assert not messages.difference(catalog), locale
