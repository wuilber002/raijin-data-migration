import json
from pathlib import Path
import subprocess


def test_success_impact_uses_previous_revision(tmp_path):
    source = Path('scripts/process-update-request.sh').read_text()
    writer = source[source.index('write_result() {'):source.index('\n\n# Optional display-only marker')]
    target = tmp_path / 'result.json'
    script = f'''set -eu
result={target}
request_id={'a'*32}
request_maintenance_id=
podman() {{ return 1; }}
update_impact() {{ printf '{{"base":"%s","target":"%s"}}' "$1" "$2"; }}
image_retention() {{ :; }}
{writer}
write_result SUCCEEDED done {'b'*40} {'b'*40} {'c'*40} 100
'''
    run = subprocess.run(['bash', '-c', script], capture_output=True, text=True)
    assert run.returncode == 0, run.stderr
    impact = json.loads(target.read_text())['impact']
    assert impact == {'base': 'c'*40, 'target': 'b'*40}
    archive = tmp_path / 'last-success.json'
    assert json.loads(archive.read_text())['impact'] == impact
    check = script.split('write_result SUCCEEDED done')[0] + f'''
write_result AVAILABLE done {'b'*40} {'d'*40} "" 100
write_result FAILED done {'b'*40} {'d'*40} "" 100
'''
    subprocess.run(['bash','-c',check],check=True)
    assert json.loads(archive.read_text())['impact'] == impact


def test_archive_preserves_all_commits_beyond_preview(tmp_path):
    source=Path('scripts/process-update-request.sh').read_text()
    writer=source[source.index('write_result() {'):source.index('\n\n# Optional display-only marker')]
    import os
    fake=tmp_path/'git'
    fake.write_text('#!/bin/sh\nfor i in $(seq 1 105); do printf "%040d\\037subject %d\\n" "$i" "$i"; done\n')
    fake.chmod(0o700)
    script=f'''set -eu
install_root={tmp_path}
result={tmp_path}/result.json
request_maintenance_id=
podman() {{ return 1; }}
update_impact() {{ echo '{{"commits_truncated":true,"commit_count":105}}'; }}
image_retention() {{ :; }}
{writer}
write_result SUCCEEDED done {'b'*40} {'b'*40} {'c'*40} 100
write_result AVAILABLE done {'b'*40} {'d'*40} "" 100
'''
    subprocess.run(['bash','-c',script],check=True,env={**os.environ,'PATH':f"{tmp_path}:{os.environ['PATH']}"})
    archive=json.loads((tmp_path/'last-success.json').read_text())
    assert archive['impact']['commits_truncated'] is False
    assert len(archive['impact']['commits'])==105
    assert archive['impact']['commits'][-1]['subject']=='subject 105'


def test_catalogue_uses_full_revisions_and_nonempty_descriptions():
    catalogue = json.loads(Path('app/static/release-notes.json').read_text())
    assert catalogue
    for revision, item in catalogue.items():
        assert len(revision) == 40 and all(ch in '0123456789abcdef' for ch in revision)
        assert item['title'].strip() and item['description'].strip()
