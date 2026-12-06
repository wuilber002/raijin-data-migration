"""Deployment setup is explicit, private, crash-resumable and independent of DB."""
import importlib.util
import json
import os
from pathlib import Path
import stat
import subprocess
import sys
from types import SimpleNamespace

import pytest

from app import console_export_setup as setup, console_export_store as files, console_export_runtime as runtime


@pytest.fixture
def paths(tmp_path):
    secrets = tmp_path/'secrets'; secrets.mkdir(mode=0o700)
    return tmp_path/'exports', secrets/'export-key.json'


def test_explicit_initialization_is_private_idempotent_and_checks_are_read_only(paths, monkeypatch):
    root, key = paths
    with pytest.raises(ValueError):
        setup.check(root, key)
    assert not root.exists() and not key.exists() and not list(key.parent.iterdir())
    first = setup.initialize(root, key)
    key_bytes, info = key.read_bytes(), key.stat()
    value = json.loads(key_bytes)
    assert value['protocol'] == 2 and len(value['key']) == 64
    assert stat.S_IMODE(info.st_mode) == 0o400 and stat.S_IMODE(root.stat().st_mode) == 0o700
    initialized, checked = setup.initialize(root, key), setup.check(root, key)
    # Free space is a live probe shared with other local work, not identity.
    assert initialized.pop('available_bytes') > 0 and checked.pop('available_bytes') > 0
    assert initialized == checked
    assert key.read_bytes() == key_bytes and key.stat().st_ino == info.st_ino
    assert first['binding'] == runtime.read_config(root, key).binding
    assert not first['database_touched'] and value['key'] not in json.dumps(first)
    files_before = sorted((p.name, p.stat().st_mtime_ns) for p in root.iterdir())
    monkeypatch.setattr(files.Store, 'initialize', lambda *_: pytest.fail('Check initialized files'))
    monkeypatch.setattr(setup, '_setup_lock', lambda *_: pytest.fail('Check creates setup lock'))
    assert setup.check(root, key)['storage_identity'] == first['storage_identity']
    assert files_before == sorted((p.name, p.stat().st_mtime_ns) for p in root.iterdir())


@pytest.mark.parametrize('phase', ['key-pending', 'store-marker', 'store-identity', 'key-published'])
def test_crash_before_or_after_final_publication_reuses_exact_key(paths, monkeypatch, phase):
    root, key = paths
    if phase == 'key-pending':
        target, method = files.Store, 'initialize'
    elif phase == 'store-marker':
        target, method = setup, '_bind_empty'
    elif phase == 'store-identity':
        target, method = setup, '_probe'
    else:
        target, method = os, 'unlink'
    original = getattr(target, method)
    def crash(*args, **kwargs):
        if phase != 'key-published' or args[0] == key.name+'.pending':
            raise RuntimeError('simulated crash')
        return original(*args, **kwargs)
    monkeypatch.setattr(target, method, crash)
    with pytest.raises(RuntimeError, match='simulated crash'):
        setup.initialize(root, key)
    pending = key.with_name(key.name+'.pending')
    before = pending.read_bytes()
    monkeypatch.setattr(target, method, original)
    result = setup.initialize(root, key)
    assert key.read_bytes() == before and not pending.exists()
    assert result['storage_identity'] == json.loads(before)['storage_identity']


@pytest.mark.parametrize('change', ['missing-store', 'missing-identity', 'other-identity', 'other-store'])
def test_final_key_never_reinitializes_lost_or_substituted_storage(paths, change):
    root, key = paths
    setup.initialize(root, key)
    original = key.read_bytes()
    if change in {'missing-store', 'other-store'}:
        root.rename(root.with_name('original-store'))
        if change == 'other-store':
            root.mkdir(mode=0o700)
    elif change == 'missing-identity':
        (root/files.IDENTITY_MARKER).unlink()
    else:
        (root/files.IDENTITY_MARKER).chmod(0o600)
        (root/files.IDENTITY_MARKER).write_bytes(b'f'*32+b'\n')
        (root/files.IDENTITY_MARKER).chmod(0o400)
    with pytest.raises(ValueError):
        setup.initialize(root, key)
    assert key.read_bytes() == original
    if change == 'missing-store':
        assert not root.exists()
    if change == 'other-store':
        assert not list(root.iterdir())
    if change == 'missing-identity':
        assert not (root/files.IDENTITY_MARKER).exists()


@pytest.mark.parametrize('legacy', [False, True])
def test_existing_unowned_data_is_not_adopted_or_given_a_new_key(paths, legacy):
    root, key = paths
    root.mkdir(mode=0o700)
    if legacy:
        files.Store(root).initialize()
    else:
        (root/'important').write_text('keep')
    before = {p.name:p.read_bytes() for p in root.iterdir()}
    with pytest.raises(ValueError, match='NOT_EMPTY'):
        setup.initialize(root, key)
    assert not key.exists() and not key.with_name(key.name+'.pending').exists()
    assert before == {p.name:p.read_bytes() for p in root.iterdir()}


@pytest.mark.parametrize('corruption', ['partial', 'legacy', 'symlink', 'public'])
def test_bad_pending_key_is_preserved_without_initializing_store(paths, corruption):
    root, key = paths
    pending = key.with_name(key.name+'.pending')
    if corruption == 'partial':
        pending.write_bytes(b'{"key":')
    elif corruption == 'legacy':
        pending.write_text(json.dumps(dict(protocol=1, generation='a'*32, key='b'*64)))
    elif corruption == 'symlink':
        target = key.parent/'outside'; target.write_bytes(b'keep'); target.chmod(0o400)
        pending.symlink_to(target)
    else:
        pending.write_bytes(b'keep')
    if corruption != 'symlink':
        pending.chmod(0o644 if corruption == 'public' else 0o400)
    before = pending.read_bytes()
    with pytest.raises(ValueError):
        setup.initialize(root, key)
    assert pending.read_bytes() == before and not root.exists() and not key.exists()


def test_setup_does_not_rotate_legacy_final_key(paths):
    root, key = paths
    key.write_text(json.dumps(dict(protocol=1, generation='a'*32, key='b'*64))); key.chmod(0o400)
    with pytest.raises(ValueError, match='LEGACY_KEY'):
        setup.initialize(root, key)
    assert not root.exists() and json.loads(key.read_text())['protocol'] == 1


def test_nonblocking_setup_lock_serializes_initializers(paths):
    root, key = paths
    with setup._setup_lock(key):
        with pytest.raises(files.Busy, match='SETUP_BUSY'):
            setup.initialize(root, key)
    assert not root.exists() and not key.exists()
    setup.initialize(root, key)


@pytest.mark.parametrize('which', ['store', 'key', 'key-parent', 'store-parent'])
def test_symlinks_are_not_followed_on_initialize_or_check(paths, tmp_path, which):
    root, key = paths
    outside = tmp_path/'outside'; outside.mkdir(mode=0o700)
    if which == 'store':
        root.symlink_to(outside, target_is_directory=True)
    elif which == 'store-parent':
        alias = tmp_path/'alias'; alias.symlink_to(outside, target_is_directory=True); root = alias/'generated'
    elif which == 'key':
        target = outside/'key'; target.write_text('keep'); target.chmod(0o400); key.symlink_to(target)
    else:
        alias = tmp_path/'alias'; alias.symlink_to(outside, target_is_directory=True); key = alias/key.name
    before = {p.name:p.read_bytes() for p in outside.iterdir()}
    for method in (setup.initialize, setup.check):
        with pytest.raises(ValueError):
            method(root, key)
    assert {p.name:p.read_bytes() for p in outside.iterdir()} == before


def test_existing_ready_jobs_are_preserved_by_repeated_setup(paths):
    root, key = paths
    result = setup.initialize(root, key)
    store = files.Store(root); store.create_job('a'*32); part = store.write_part('a'*32, 0, b'original\n')
    again = setup.initialize(root, key)
    assert again['binding'] == result['binding']
    assert store.read_part('a'*32, part) == b'original\n'


def test_cli_requires_confirmation_and_never_imports_application_or_database(paths, capsys):
    root, key = paths
    spec = importlib.util.spec_from_file_location('export_storage_cli', 'scripts/console-export-storage.py')
    script = importlib.util.module_from_spec(spec); spec.loader.exec_module(script)
    arguments = ['--store', str(root), '--key-file', str(key)]
    with pytest.raises(SystemExit) as error:
        script.main(['initialize', *arguments])
    assert error.value.code == 2 and not root.exists() and not key.exists()
    assert script.main(['check', *arguments]) == 2
    assert not root.exists() and not list(key.parent.iterdir())
    capsys.readouterr()
    assert script.main(['initialize', *arguments, '--confirm']) == 0
    output = json.loads(capsys.readouterr().out)
    assert output['state'] == 'VERIFIED' and not output['database_touched']
    environment = dict(os.environ, PYTHONPATH=str(Path.cwd()), DATABASE_URL='invalid-do-not-connect', POSTGRES_PASSWORD_FILE='/must/not/read')
    checked = subprocess.run([sys.executable, '-c',
        "import runpy,sys; sys.argv=['console-export-storage.py','check',*sys.argv[1:]]; "
        "runpy.run_path('scripts/console-export-storage.py',run_name='__main__')", *arguments],
        env=environment, text=True, capture_output=True, timeout=30)
    assert checked.returncode == 0, checked.stderr
    assert json.loads(checked.stdout)['binding'] == output['binding']


def test_overlapping_paths_are_rejected_without_io(tmp_path):
    root = tmp_path/'exports'
    with pytest.raises(ValueError, match='OVERLAP'):
        setup.initialize(root, root/'key')
    assert not root.exists()


@pytest.mark.parametrize('defect', [None, 'symlink', 'public-key', 'public-store', 'foreign-key', 'nonempty-marker', 'missing-store',
    'native-public','native-nonempty','native-symlink','native-owner'])
def test_host_mount_metadata_validation_is_closed_and_read_only(monkeypatch, defect):
    body = Path('scripts/console-export-mounts.sh').read_text().split("<<'PY' || return 2\n",1)[1].split('\nPY\n',1)[0]
    paths = ['/etc/raijin-data-migration/console-export-storage.enabled', '/var/lib/raijin-data-migration/console-exports',
        '/etc/raijin-data-migration/console-exports/signing.json','/etc/raijin-data-migration/console-export-native.enabled']
    def information(path):
        name = str(path)
        mode, size = (stat.S_IFDIR|0o755, 0)
        if name == paths[0]:
            mode, size = stat.S_IFREG|0o600, 1 if defect == 'nonempty-marker' else 0
        elif name == paths[1]:
            if defect == 'missing-store':
                raise FileNotFoundError()
            mode = stat.S_IFDIR|(0o755 if defect == 'public-store' else 0o700)
        elif name == paths[2]:
            mode, size = stat.S_IFREG|(0o644 if defect == 'public-key' else 0o400), 180
        elif name == paths[3]:
            mode, size = stat.S_IFREG|(0o644 if defect == 'native-public' else 0o600), 1 if defect=='native-nonempty' else 0
            if defect=='native-symlink':mode=stat.S_IFLNK|0o777
        elif name == '/etc/raijin-data-migration/console-exports' and defect == 'symlink':
            mode = stat.S_IFLNK|0o777
        foreign=(defect=='foreign-key' and name==paths[2]) or (defect=='native-owner' and name==paths[3])
        return SimpleNamespace(st_mode=mode, st_size=size, st_uid=999 if foreign else 0)
    monkeypatch.setattr(Path, 'lstat', information)
    monkeypatch.setattr(sys, 'argv', ['-', *paths])
    if defect:
        with pytest.raises(SystemExit) as error:
            exec(compile(body, '<host-mount-preflight>', 'exec'), {})
        assert error.value.code == 2
    else:
        exec(compile(body, '<host-mount-preflight>', 'exec'), {})


def test_default_launcher_no_export_mounts_or_init_and_only_controller_gets_writable_store(tmp_path):
    script = Path('scripts/console-export-mounts.sh').read_text()
    marker = tmp_path/'enabled'
    script = script.replace('/etc/raijin-data-migration/console-export-storage.enabled', str(marker))
    script = script.replace('/etc/raijin-data-migration/console-export-native.enabled', str(tmp_path/'native'))
    result = subprocess.run(['bash', '-eu', '-c', script+'\npodman() { exit 88; }; python3() { exit 89; }; raijin_console_export_mounts; '
        '[[ ${#console_export_web[@]} == 0 && ${#console_export_controller[@]} == 0 ]]'], text=True, capture_output=True)
    assert result.returncode == 0, result.stderr
    marker.touch(mode=0o600)
    # Mock process execution, not claim an actual container/mount integration.
    result = subprocess.run(['bash', '-eu', '-c', script+'\nimage=example; python3() { return 0; }; podman() { return 23; }; '
        'if raijin_console_export_mounts; then exit 99; fi; [[ ${#console_export_web[@]} == 0 && ${#console_export_controller[@]} == 0 ]]'],
        text=True, capture_output=True)
    assert result.returncode == 0, result.stderr
    result = subprocess.run(['bash', '-eu', '-c', script+'\nimage=example; python3() { return 0; }; podman() { return 0; }; '
        'raijin_console_export_mounts; declare -p console_export_web console_export_controller'], text=True, capture_output=True)
    assert result.returncode == 0, result.stderr
    web, controller = result.stdout.splitlines()
    assert 'console-exports,ro=true' in web and 'console-exports,ro=true' not in controller
    assert 'console-export-key.json,ro=true' in web and 'console-export-key.json,ro=true' in controller
    launcher = Path('scripts/start-runtime.sh').read_text()
    section = launcher[launcher.index('if [[ "$worker_role" == raikou-shin ]]; then'):launcher.index('elif [[ "$worker_role" == raikou-sei ]]; then')]
    assert '"${console_export_controller[@]}"' in section
    assert launcher.count('"${console_export_controller[@]}"') == 1
    assert '"${console_export_web[@]}"' in launcher
    assert 'if [[ "$runtime_component" == full || "$runtime_component" == web || "$runtime_component" == controller ]]; then\n  source "$install_root/scripts/console-export-mounts.sh"' in launcher
    assert 'console-export-storage.py initialize' not in script


def test_compose_override_is_explicit_and_cannot_create_missing_bind_paths():
    import yaml
    document = yaml.safe_load(Path('docker-compose.console-exports.yml').read_text())
    assert set(document['services']) == {'app', 'raikou-shin'}
    for name, service in document['services'].items():
        assert len(service['volumes']) == 2
        for volume in service['volumes']:
            assert volume['type'] == 'bind' and volume['bind'] == dict(create_host_path=False, selinux='z')
            assert ':?set initialized' in volume['source']
            assert bool(volume.get('read_only')) == (name == 'app' or volume['target'].startswith('/run/secrets/'))
    assert 'CONSOLE_EXPORT' not in Path('docker-compose.yml').read_text()
