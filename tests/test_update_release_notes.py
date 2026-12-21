import json
from pathlib import Path
import subprocess

import pytest
from scripts import release_notes


def test_installed_commit_notes_and_validation(tmp_path):
    def git(*args):
        return subprocess.check_output(['git', '-C', str(tmp_path), '-c', 'user.name=Test',
            '-c', 'user.email=test@example.org', '-c', 'commit.gpgsign=false', *args], text=True).strip()
    git('init', '-q')
    git('commit', '--allow-empty', '-m', 'Base')
    base = git('rev-parse', 'HEAD')
    (tmp_path/'scripts').mkdir()
    reader = Path('scripts/release_notes.py')
    (tmp_path/reader).write_bytes(reader.read_bytes())
    git('add', 'scripts')
    git('commit', '-m', 'Funcional', '-m', 'Private body',
        '-m', 'Release-Title: Título\nRelease-Note: Primeira linha\n e segunda.')
    functional = git('rev-parse', 'HEAD')
    (tmp_path/'README.md').write_text('Docs')
    git('add', 'README.md')
    git('commit', '-m', 'Docs', '-m', 'Release-Skip: true')
    target = git('rev-parse', 'HEAD')
    notes = release_notes.notes(tmp_path, base, target, strict=True)
    assert notes[functional] == {'release_note': {'title':'Título', 'description':'Primeira linha e segunda.'}}
    assert notes[target] == {'release_skip':True}
    source = Path('scripts/process-update-request.sh').read_text()
    writer = source[source.index('write_result() {'):source.index('\n\n# Optional display-only marker')]
    impact = json.dumps({'commits':[dict(revision=rev,subject='Test') for rev in notes]})
    script = f'''set -eu
install_root={tmp_path}
result={tmp_path}/result.json
request_id={'a'*32}
request_maintenance_id=
podman() {{ return 1; }}
update_impact() {{ echo '{impact}'; }}
image_retention() {{ :; }}
{writer}
write_result SUCCEEDED done {target} {target} {base} 100
'''
    subprocess.run(['bash', '-c', script], check=True)
    for file in ('result.json', 'last-success.json'):
        rows = json.loads((tmp_path/file).read_text())['impact']['commits']
        assert rows[0]['release_skip'] is True
        assert rows[1]['release_note'] == notes[functional]['release_note']
    (tmp_path/'app.py').write_text('pass')
    git('add', 'app.py')
    git('commit', '-m', 'Missing')
    with pytest.raises(ValueError, match='Release-Title'):
        release_notes.notes(tmp_path, target, 'HEAD', strict=True)
    git('commit', '--amend', '-m', 'Invalid', '-m', 'Release-Skip: true')
    with pytest.raises(ValueError, match='Release-Skip'):
        release_notes.notes(tmp_path, target, 'HEAD', strict=True)


@pytest.mark.parametrize('text', ['Release-Title: a', 'Release-Title: a\nRelease-Note: ',
    'Release-Title: a\nRelease-Note: b\nRelease-Note: c', 'Release-Title: a\nRelease-Note: '+'x'*601])
def test_invalid_trailers(text):
    with pytest.raises(ValueError):
        release_notes.parse(text)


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
