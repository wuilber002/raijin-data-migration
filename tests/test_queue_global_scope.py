import json
import shutil
import subprocess
from pathlib import Path

import pytest


def test_queue_has_no_project_selector_and_uses_global_monitor():
    html = Path('app/static/index.html').read_text()
    scoped = html[html.index('const projectScopedReadPaths='):html.index('function projectScopedPath')]
    monitor = Path('app/static/restore-monitor.js').read_text()
    assert 'id="queue-project-select"' not in html
    assert "'/api/transfer-queue'" not in scoped
    assert 'const selected=()=>0;' in monitor
    assert "if(project!==0)return;" in monitor


def test_queue_readers_explicitly_use_global_context():
    html = Path('app/static/index.html').read_text()
    for marker in ('const transferQueuePanelReader=', 'const deepAuditPanelReader='):
        declaration = html.split(marker, 1)[1].split('\n', 1)[0]
        assert 'globalRead:true' in declaration
        assert 'raijinSelectedProjectId' not in declaration
    for name in ('active-operations.js', 'console-discovery-panel.js'):
        assert 'globalRead: true' in Path('app/static', name).read_text()
    assert "path:sourceId?`/api/flight-board?source_id=${sourceId}`:'/api/flight-board'" in html


def test_queue_scope_and_publication_are_global():
    if not shutil.which('node'):
        pytest.skip('node is required')
    html = Path('app/static/index.html').read_text()
    declaration = html[html.index('const projectScopedReadPaths='):html.index("if(requestedProjectId&&")]
    router = Path('app/static/console-publication-refresh.js').read_text()
    script = f"""
      global.window={{raijinSelectedProjectId:'42'}};
      global.document={{dispatchEvent(){{}}}};
      global.Event=function(){{}};
      {declaration}
      {router}
      const router=window.RaijinPublicationRefresh;
      const context={{view:'queue',projectId:'42'}};
      process.stdout.write(JSON.stringify({{
        transfer:projectScopedPath('/api/transfer-queue'),
        other:projectScopedPath('/api/deep-audits'),
        global:router.actions({{kind:'CONSOLE_PROJECTION_PUBLISHED',family:'transfer-queue',migration_project_id:null}},context),
        regional:router.actions({{kind:'CONSOLE_PROJECTION_PUBLISHED',family:'transfer-queue',migration_project_id:42}},context)
      }}));
    """
    result = json.loads(subprocess.run(['node', '-e', script], capture_output=True, text=True, check=True).stdout)
    assert result == {'transfer': '/api/transfer-queue', 'other': '/api/deep-audits?project_id=42',
                      'global': ['transfer'], 'regional': []}
    assert 'id="queue-project-select"' not in html
