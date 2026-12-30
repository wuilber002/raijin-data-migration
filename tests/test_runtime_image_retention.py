"""Real retention state machine with inert Podman; never deletes host images."""
import copy
import fcntl
import json
import os
from pathlib import Path
import subprocess

import pytest

from scripts import runtime_image_retention as r

ROOT = Path(__file__).resolve().parents[1]
REQUEST = 'f' * 32


def revision(number):
    return f'{number:040x}'


def identity(number):
    return f'{number:064x}'


def image(number, *, managed=True, names=None, parent=None):
    return dict(id=identity(number), names=names if names is not None else [f'{r.REPOSITORY}:{revision(number)}'],
        labels={r.LABEL: '1', r.REVISION_LABEL: revision(number)} if managed else {}, parent=parent)


class FakePodman:
    def __init__(self):
        self.catalog = {identity(1): image(1, managed=False)}
        self.runtime = {name: dict(image=identity(1), running=True) for name in r.COMPONENTS[:6]}
        self.commands = []
        self.no_prune = True
        self.error = None
        self.on_inspect = None
        self.on_containers = None

    def images(self):
        return copy.deepcopy(self.catalog)

    def containers(self):
        if self.on_containers:
            self.on_containers(self)
        return copy.deepcopy(self.runtime)

    def inspect(self, reference):
        if self.on_inspect:
            self.on_inspect(self, reference)
        for item in self.catalog.values():
            if reference in item['names'] or reference == item['id']:
                return copy.deepcopy(item)
        raise r.Unsafe('PODMAN_UNAVAILABLE')

    def call(self, *args, json_output=True):
        self.commands.append(args)
        if args == ('image', 'rm', '--help'):
            return '--no-prune' if self.no_prune else '--force --all'
        assert args[:3] == ('image', 'rm', '--no-prune') and len(args) == 4
        if self.error:
            raise r.Unsafe(self.error)
        matches = [item for item in self.catalog.values() if args[3] in item['names'] or args[3] == item['id']]
        assert len(matches) == 1
        item = matches[0]
        assert all(value['image'] != item['id'] for value in self.runtime.values())
        assert not any(value['parent'] == item['id'] for value in self.catalog.values())
        del self.catalog[item['id']]
        return ''

    def deploy(self, number, strategy='FULL_CONTROLLED_RESTART'):
        self.catalog[identity(number)] = image(number)
        for name in r.STRATEGIES[strategy]:
            self.runtime[name] = dict(image=identity(number), running=True)


@pytest.fixture
def setup(tmp_path):
    root = tmp_path / 'private'
    r.secure_root(root)
    return root, FakePodman()


def update(setup, number, strategy='FULL_CONTROLLED_RESTART', keep=2):
    root, podman = setup
    r.prepare(root, podman, revision(number), REQUEST, strategy)
    podman.deploy(number, strategy)
    return r.complete(root, podman, revision(number), REQUEST, keep)


def removed(podman):
    return [cmd[3] for cmd in podman.commands if cmd[:3] == ('image', 'rm', '--no-prune')]


def test_grandfathers_all_2306_existing_images_even_if_already_labelled(setup):
    root, podman = setup
    podman.catalog.update({identity(i): image(i) for i in range(2, 2307)})
    for number in range(3000, 3005):
        result = update(setup, number)
        assert result['baseline_images'] == 2306
    assert removed(podman) == [f'{r.REPOSITORY}:{revision(i)}' for i in (3000, 3001)]
    assert set(identity(i) for i in range(1, 2307)) <= set(podman.catalog)
    assert r.journal(root)['history']['raijin-app'] == [identity(i) for i in (3004, 3003, 3002)]


@pytest.mark.parametrize('strategy', list(r.STRATEGIES))
def test_current_and_two_real_previous_revisions_per_component(setup, strategy):
    root, podman = setup
    for number in range(2, 7):
        assert update(setup, number, strategy)['state'] == 'SUCCEEDED'
    state = r.journal(root)
    for name in r.COMPONENTS[:6]:
        assert state['history'][name] == ([identity(i) for i in (6, 5, 4)]
            if name in r.STRATEGIES[strategy] else [identity(1)])
    assert set(podman.catalog) == {identity(i) for i in (1, 4, 5, 6)}


def test_many_web_updates_do_not_evict_worker_rollback_images(setup):
    root, podman = setup
    for number in range(2, 5):
        update(setup, number)
    for number in range(5, 11):
        update(setup, number, 'WEB_ONLY_ROLLING')
    assert {identity(i) for i in (2, 3, 4, 8, 9, 10)} <= set(podman.catalog)
    assert r.journal(root)['history']['raijin-raikou-ko'] == [identity(i) for i in (4, 3, 2)]


def test_stopped_and_unrelated_containers_protect_their_images(setup):
    root, podman = setup
    for number in range(2, 5):
        update(setup, number)
    podman.runtime['unrelated-stopped'] = dict(image=identity(2), running=False)
    assert update(setup, 5)['removed'] == 0
    assert identity(2) in podman.catalog


@pytest.mark.parametrize('change', ['foreign', 'alias', 'unlabelled', 'future-label', 'wrong-revision', 'dangling'])
def test_only_exact_managed_namespace_and_revision_are_eligible(setup, change):
    root, podman = setup
    update(setup, 2)
    item = image(50)
    if change == 'foreign': item['names'] = ['localhost/another-app:stable']
    if change == 'alias': item['names'].append('localhost/another-app:stable')
    if change == 'unlabelled': item['labels'] = {}
    if change == 'future-label': item['labels'][r.LABEL] = '2'
    if change == 'wrong-revision': item['labels'][r.REVISION_LABEL] = revision(51)
    if change == 'dangling': item['names'] = []
    podman.catalog[item['id']] = item
    assert update(setup, 3)['removed'] == 0
    assert item['id'] in podman.catalog


@pytest.mark.parametrize('change', ['wrong-request', 'wrong-revision', 'not-running', 'wrong-image', 'other-component'])
def test_no_cleanup_without_matching_preparation_and_verified_runtime(setup, change):
    root, podman = setup
    for number in range(2, 5): update(setup, number)
    strategy = 'WEB_ONLY_ROLLING'
    r.prepare(root, podman, revision(5), REQUEST, strategy)
    before = r.journal(root)['history']
    podman.deploy(5, strategy)
    request_id, rev = REQUEST, revision(5)
    if change == 'wrong-request': request_id = 'e' * 32
    if change == 'wrong-revision': rev = revision(6)
    if change == 'not-running': podman.runtime['raijin-app']['running'] = False
    if change == 'wrong-image': podman.runtime['raijin-app']['image'] = identity(4)
    if change == 'other-component': podman.runtime['raijin-raikou-ko']['image'] = identity(2)
    with pytest.raises(r.Unsafe): r.complete(root, podman, rev, request_id)
    assert not removed(podman) and r.journal(root)['history'] == before


def test_failed_prepare_cannot_reuse_old_authorization(setup, monkeypatch):
    root, podman = setup
    r.prepare(root, podman, revision(2), REQUEST, 'FULL_CONTROLLED_RESTART')
    monkeypatch.setattr(podman, 'images', lambda: (_ for _ in ()).throw(r.Unsafe('PODMAN_UNAVAILABLE')))
    with pytest.raises(r.Unsafe): r.prepare(root, podman, revision(2), REQUEST, 'FULL_CONTROLLED_RESTART')
    assert r.journal(root)['pending'] is None
    with pytest.raises(r.Unsafe): r.complete(root, podman, revision(2), REQUEST)
    assert not removed(podman)


@pytest.mark.parametrize('failure', ['unsupported', 'delete-failed', 'reinspect-failed'])
def test_cleanup_problem_is_warning_and_preserves_committed_rollback_pins(setup, failure):
    root, podman = setup
    for number in range(2, 5): update(setup, number)
    if failure == 'unsupported': podman.no_prune = False
    if failure == 'delete-failed': podman.error = 'PODMAN_UNAVAILABLE'
    if failure == 'reinspect-failed':
        def unavailable(_podman, reference):
            if reference.endswith(revision(2)): raise r.Unsafe('PODMAN_UNAVAILABLE')
        podman.on_inspect = unavailable
    result = update(setup, 5)
    assert result['state'] == 'WARNING' and result['removed'] == 0
    assert result['deferred'] == result['candidates'] == 1
    assert r.journal(root)['history']['raijin-app'] == [identity(i) for i in (5, 4, 3)]
    assert identity(2) in podman.catalog


@pytest.mark.parametrize('race', ['new-container', 'retag'])
def test_revalidates_each_candidate_immediately_before_removal(setup, race):
    root, podman = setup
    for number in range(2, 5): update(setup, number)
    if race == 'new-container':
        calls = []
        def start(p):
            calls.append(True)
            if len(calls) == 3: p.runtime['appeared'] = dict(image=identity(2), running=True)
        podman.on_containers = start
    else:
        def retag(p, reference):
            if reference.endswith(revision(2)): p.catalog[identity(2)]['labels'][r.LABEL] = 'changed'
        podman.on_inspect = retag
    assert update(setup, 5)['removed'] == 0
    assert identity(2) in podman.catalog


def test_deletion_limit_and_no_recursive_or_force_commands(setup, monkeypatch):
    root, podman = setup
    update(setup, 2)
    podman.catalog.update({identity(i): image(i) for i in range(50, 80)})
    monkeypatch.setattr(r, 'MAX_REMOVALS', 3)
    result = update(setup, 3)
    assert result['removed'] == 3 and result['deferred'] == 27
    assert all(len(cmd) == 4 and cmd[2] == '--no-prune' for cmd in podman.commands if cmd[-1] != '--help')


@pytest.mark.parametrize('change', ['protocol', 'bool-protocol', 'baseline', 'history', 'pending'])
def test_corrupt_or_future_journal_fails_closed(setup, change):
    root, podman = setup
    r.prepare(root, podman, revision(2), REQUEST, 'FULL_CONTROLLED_RESTART')
    value = r.journal(root)
    if change == 'protocol': value['protocol'] = 2
    if change == 'bool-protocol': value['protocol'] = True
    if change == 'baseline': value['baseline'] = ['not-an-id']
    if change == 'history': value['history'] = {'foreign-component': [identity(1)]}
    if change == 'pending': value['pending'] = None
    r.save(root, 'state.json', value)
    podman.deploy(2)
    with pytest.raises(r.Unsafe): r.complete(root, podman, revision(2), REQUEST)
    assert not removed(podman)


def test_private_store_rejects_symlink_permissions_and_keeps_atomic_old_state(tmp_path, monkeypatch):
    root = tmp_path / 'private'; r.secure_root(root)
    r.save(root, 'state.json', {'value': 'old'})
    original = os.replace
    monkeypatch.setattr(os, 'replace', lambda *_: (_ for _ in ()).throw(OSError('fail')))
    with pytest.raises(OSError): r.save(root, 'state.json', {'value': 'new'})
    assert r.load(root, 'state.json') == {'value': 'old'}
    assert list(root.iterdir()) == [root / 'state.json']
    monkeypatch.setattr(os, 'replace', original)
    (root / 'state.json').chmod(0o644)
    with pytest.raises(r.Unsafe): r.load(root, 'state.json')
    link = tmp_path / 'link'; link.symlink_to(root, target_is_directory=True)
    with pytest.raises(r.Unsafe): r.secure_root(link)
    (root / 'state.json').unlink(); (root / 'state.json').symlink_to(tmp_path / 'unrelated')
    with pytest.raises(OSError): r.load(root, 'state.json')


def test_private_status_is_readonly_allowlisted_and_does_not_invoke_podman(setup):
    root, _podman = setup
    r.save(root, 'report.json', dict(state='WARNING', code='PODMAN_UNAVAILABLE', password='not-public'))
    before = (root / 'report.json').read_bytes()
    assert r.public_status(root) == dict(state='WARNING', code='PODMAN_UNAVAILABLE')
    assert (root / 'report.json').read_bytes() == before
    assert r.public_status(root / 'missing') == dict(state='NOT_INITIALIZED')
    assert not (root / 'missing').exists()


def test_manual_call_cannot_overlap_an_update_lock(tmp_path):
    path = tmp_path / 'update.lock'
    with path.open('w') as stream:
        fcntl.flock(stream, fcntl.LOCK_EX | fcntl.LOCK_NB)
        with pytest.raises(r.Unsafe, match='UPDATE_LOCK_BUSY'):
            with r.update_lock(path): pytest.fail('Concurrent cleanup entered')


def test_inherited_updater_fd_remains_locked_after_helper_exit(tmp_path):
    path = tmp_path / 'update.lock'
    script = '''set -eu
exec 9>"$LOCK"
flock -n 9
python3 -c 'from pathlib import Path; import os; from scripts import runtime_image_retention as r
with r.update_lock(Path(os.environ["LOCK"])): pass'
if flock -n "$LOCK" -c true; then exit 99; fi
'''
    result = subprocess.run(['bash', '-c', script], env=dict(os.environ, LOCK=str(path), PYTHONPATH=str(ROOT)),
        text=True, capture_output=True, timeout=10)
    assert result.returncode == 0, result.stderr


def function(source, name):
    start = source.index(name + '() {')
    # A Python dictionary inside the heredoc also ends with a bare brace.
    if name == 'write_result':
        return source[start:source.index('\n}\n', source.index('\nPY\n', start)) + 2]
    return source[start:source.index('\n}\n', start) + 2]


@pytest.mark.parametrize('state', ['SUCCEEDED', 'FAILED', 'ROLLED_BACK', 'REJECTED', 'VERIFYING'])
def test_real_host_hook_runs_cleanup_only_after_success(tmp_path, state):
    source = (ROOT / 'scripts/process-update-request.sh').read_text()
    trace = tmp_path / 'trace'
    harness = '''set -eu
request_maintenance_id=
podman() { echo 123; }
update_impact() { echo '{}'; }
image_retention() { printf '%s\\n' "$*" >>"$TRACE"; }
'''
    result = subprocess.run(['bash', '-c', harness + function(source, 'write_result')
        + f'\nwrite_result {state} test {revision(2)} {revision(2)}\n'],
        env=dict(os.environ, result=str(tmp_path / 'result.json'), TRACE=str(trace)),
        capture_output=True, text=True, timeout=10)
    assert result.returncode == 0, result.stderr
    assert trace.exists() == (state == 'SUCCEEDED')
    if trace.exists(): assert trace.read_text().strip() == 'success ' + revision(2)


def test_host_retention_failure_is_nonfatal_and_disabled_policy_does_not_run_it():
    source = (ROOT / 'scripts/process-update-request.sh').read_text()
    for enabled in ('true', 'false'):
        harness = '''set -eu
image_retention_previous=2
timeout() { echo attempted; return 1; }
'''
        result = subprocess.run(['bash', '-c', harness + function(source, 'image_retention')
            + f'\nimage_retention_enabled={enabled}\nimage_retention success {revision(2)}\necho HEALTHY\n'],
            text=True, capture_output=True, timeout=10)
        assert result.returncode == 0 and 'HEALTHY' in result.stdout
        assert ('attempted' in result.stdout) == (enabled == 'true')


def test_both_builders_label_only_new_images_and_prepare_precedes_build_and_backup():
    source = (ROOT / 'scripts/process-update-request.sh').read_text()
    bootstrap = (ROOT / 'scripts/bootstrap.sh').read_text()
    assert '--label io.raijin.image-retention=1' in source and '--label io.raijin.image-retention=1' in bootstrap
    assert 'runtime_image_retention.py" /usr/local/sbin/raijin-image-retention' in bootstrap
    apply = source[source.index('apply_update() {'):]
    # Selective and full rollouts both take the mandatory backup after image
    # retention preparation; selective application starts only afterwards.
    first_backup=apply.index('"$backup" --reason update')
    assert apply.index('image_retention prepare') < first_backup < apply.index('apply_web_only_update')
    assert apply.index('"$backup" --reason update',first_backup+1) > apply.index('apply_web_only_update')
    status = (ROOT / 'scripts/write-platform-status.sh').read_text()
    assert 'runtime_image_retention' in status and 'raijin-image-retention status' in status


def test_real_cli_lifecycle_with_private_journal_lock_and_warning_reporting(setup, tmp_path, monkeypatch, capsys):
    import sys
    root, podman = setup
    monkeypatch.setattr(r, 'ROOT', root)
    monkeypatch.setattr(r, 'UPDATE_LOCK', tmp_path / 'update.lock')
    monkeypatch.setattr(r, 'require_root', lambda: None)
    monkeypatch.setattr(r, 'Podman', lambda: podman)
    def invoke(action, number):
        monkeypatch.setattr(sys, 'argv', ['retention', action, '--revision', revision(number), '--request-id', REQUEST])
        status = r.main()
        return status, json.loads(capsys.readouterr().out)
    for number in range(2, 6):
        assert invoke('prepare', number)[0] == 0
        podman.deploy(number)
        code, result = invoke('success', number)
        assert code == 0 and result['state'] == 'SUCCEEDED'
    assert removed(podman) == [f'{r.REPOSITORY}:{revision(2)}']
    assert invoke('success', 5)[0] == 1  # No replay of a completed authorization.
    assert r.public_status(root)['code'] == 'SUCCESS_WITHOUT_PREPARATION'


@pytest.mark.parametrize('policy', ['0', '1', '11', '-1'])
def test_cli_rejects_unsafe_rollback_policy_before_any_podman_use(monkeypatch, policy, capsys):
    import sys
    monkeypatch.setattr(r, 'require_root', lambda: None)
    monkeypatch.setattr(r, 'Podman', lambda: pytest.fail('Invalid policy reached Podman'))
    monkeypatch.setattr(sys, 'argv', ['retention', 'prepare', '--revision', revision(2), '--keep-previous', policy])
    assert r.main() == 1
    assert json.loads(capsys.readouterr().out)['code'] == 'POLICY_INVALID'


def test_cli_requires_root_even_for_an_apparently_valid_update(monkeypatch, capsys):
    import sys
    monkeypatch.setattr(os, 'geteuid', lambda: 1000)
    monkeypatch.setattr(sys, 'argv', ['retention', 'prepare', '--revision', revision(2)])
    assert r.main() == 1
    assert json.loads(capsys.readouterr().out)['code'] == 'ROOT_REQUIRED'


def test_new_build_parent_images_are_reclaimed_but_preexisting_parents_never_are(setup):
    root, podman = setup
    podman.catalog[identity(90)] = image(90, names=[], managed=False)
    podman.catalog[identity(1)]['parent'] = identity(90)
    for number in range(2, 6):
        r.prepare(root, podman, revision(number), REQUEST, 'FULL_CONTROLLED_RESTART')
        podman.catalog[identity(number + 100)] = image(number + 100, names=[], managed=False, parent=identity(90))
        podman.deploy(number)
        podman.catalog[identity(number)]['parent'] = identity(number + 100)
        r.complete(root, podman, revision(number), REQUEST)
    assert removed(podman) == [f'{r.REPOSITORY}:{revision(2)}', identity(102)]
    assert identity(90) in podman.catalog
    assert {identity(i) for i in (3, 4, 5, 103, 104, 105)} <= set(podman.catalog)


def test_orphan_parent_cleanup_resumes_next_update_after_bounded_step(setup, monkeypatch):
    root, podman = setup
    update(setup, 2)
    podman.catalog[identity(90)] = image(90, names=[], managed=False)
    podman.catalog[identity(50)] = image(50, parent=identity(90))
    monkeypatch.setattr(r, 'MAX_REMOVALS', 1)
    first = update(setup, 3)
    assert first['removed'] == 1 and first['deferred'] == 1
    assert identity(90) in podman.catalog
    assert update(setup, 4)['removed'] == 1
    assert identity(90) not in podman.catalog


def test_other_image_or_new_tag_protects_shared_parent_even_without_a_container(setup):
    root, podman = setup
    update(setup, 2)
    podman.catalog[identity(90)] = image(90, names=[], managed=False)
    podman.catalog[identity(50)] = image(50, parent=identity(90))
    podman.catalog[identity(60)] = image(60, managed=False, names=['localhost/unrelated:latest'], parent=identity(90))
    assert update(setup, 3)['removed'] == 1
    assert identity(90) in podman.catalog and identity(60) in podman.catalog
    del podman.catalog[identity(60)]
    podman.catalog[identity(90)]['names'] = ['localhost/retagged:latest']
    assert update(setup, 4)['removed'] == 0
    assert identity(90) in podman.catalog


def test_podman_adapter_reads_all_ids_tags_parents_and_stopped_containers(monkeypatch):
    podman = r.Podman()
    calls = []
    def call(*args, json_output=True):
        calls.append(args)
        if args[0] == 'images':
            return [dict(Id=identity(1), Names=[f'{r.REPOSITORY}:{revision(1)}'], RepoTags=None,
                         Labels={r.LABEL: '1', r.REVISION_LABEL: revision(1)}, ParentId=identity(2))]
        if args[0] == 'ps': return identity(8) + '\n'
        if args[0] == 'container':
            return [dict(Id=identity(8), Name='/stopped-unrelated', Image='sha256:' + identity(1), State=dict(Running=False))]
        return [dict(Id=identity(1), RepoTags=[f'{r.REPOSITORY}:{revision(1)}'],
                     Config=dict(Labels={r.LABEL: '1', r.REVISION_LABEL: revision(1)}), Parent=identity(2))]
    monkeypatch.setattr(podman, 'call', call)
    rows = podman.images()
    assert calls[0] == ('images', '--all', '--no-trunc', '--format=json')
    assert rows[identity(1)] == image(1, parent=identity(2))
    assert podman.inspect('reference') == rows[identity(1)]
    assert podman.containers() == {'stopped-unrelated': dict(image=identity(1), running=False)}


@pytest.mark.parametrize('kind', ['nonzero', 'timeout', 'invalid-json', 'deadline'])
def test_podman_failure_never_exposes_subprocess_output_or_provider_secrets(monkeypatch, kind):
    podman = r.Podman()
    def run(*args, **kwargs):
        assert kwargs['stderr'] == subprocess.DEVNULL
        if kind == 'nonzero': raise subprocess.CalledProcessError(125, args[0], stderr='secret')
        if kind == 'timeout': raise subprocess.TimeoutExpired(args[0], 10)
        if kind == 'deadline': pytest.fail('Expired budget launched Podman')
        return subprocess.CompletedProcess(args[0], 0, stdout='secret-not-json')
    monkeypatch.setattr(subprocess, 'run', run)
    if kind == 'deadline': podman.deadline = 0
    with pytest.raises(r.Unsafe) as error: podman.call('images')
    assert 'secret' not in str(error.value)


def test_status_collector_failure_produces_one_valid_json_document():
    source = (ROOT / 'scripts/write-platform-status.sh').read_text()
    start = source.index('if ! image_retention_json=')
    snippet = source[start:source.index('\nfi', start) + 3]
    script = '''set -eu
python3() { echo '{"state":"WARNING"}'; return 1; }
''' + snippet + '\nprintf "%s" "$image_retention_json"\n'
    result = subprocess.run(['bash', '-c', script], capture_output=True, text=True, timeout=10)
    assert result.returncode == 0
    assert json.loads(result.stdout) == dict(state='UNAVAILABLE')


@pytest.mark.parametrize('native', ['enabled', 'disabled'])
def test_full_updates_validate_optional_export_worker_without_blocking_retention(setup, native):
    root, podman = setup
    podman.runtime[r.COMPONENTS[-1]] = dict(image=identity(1), running=True)
    r.prepare(root, podman, revision(2), REQUEST, 'FULL_CONTROLLED_RESTART')
    podman.deploy(2)
    if native == 'enabled': podman.runtime[r.COMPONENTS[-1]]['image'] = identity(2)
    else: del podman.runtime[r.COMPONENTS[-1]]
    assert r.complete(root, podman, revision(2), REQUEST)['state'] == 'SUCCEEDED'
    if native == 'enabled':
        assert r.journal(root)['history'][r.COMPONENTS[-1]] == [identity(2), identity(1)]


def test_external_images_are_not_mislabeled_as_successful_worker_rollbacks(setup):
    root, podman = setup
    for number in range(2, 5): update(setup, number)
    podman.catalog[identity(90)] = image(90)
    podman.runtime['raijin-raikou-ko']['image'] = identity(90)
    update(setup, 5, 'WEB_ONLY_ROLLING')
    assert r.journal(root)['history']['raijin-raikou-ko'] == [identity(i) for i in (4, 3, 2)]
    assert identity(90) in podman.catalog
    update(setup, 6, 'DISCOVERY_WORKER_ROLLING')
    assert r.journal(root)['history']['raijin-raikou-ko'] == [identity(i) for i in (6, 4, 3)]
    assert identity(90) in podman.catalog  # Actual pre-update rollback pinned for this operation.
