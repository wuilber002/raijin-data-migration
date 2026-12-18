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


def test_catalogue_uses_full_revisions_and_nonempty_descriptions():
    catalogue = json.loads(Path('app/static/release-notes.json').read_text())
    assert catalogue
    for revision, item in catalogue.items():
        assert len(revision) == 40 and all(ch in '0123456789abcdef' for ch in revision)
        assert item['title'].strip() and item['description'].strip()
