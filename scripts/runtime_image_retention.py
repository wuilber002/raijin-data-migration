#!/usr/bin/env python3
"""Host-only, future-only image retention. No database, cloud or general prune."""
import argparse
from contextlib import contextmanager
import fcntl
import json
import os
from pathlib import Path
import re
import stat
import subprocess
import tempfile
import time

ROOT = Path('/var/lib/raijin-data-migration/image-retention')
UPDATE_LOCK = Path('/var/lib/raijin-data-migration/update-control/lock')
REPOSITORY = 'localhost/raijin-data-migration'
LABEL = 'io.raijin.image-retention'
REVISION_LABEL = 'io.raijin.revision'
SHA = re.compile(r'[0-9a-f]{40}')
IMAGE_ID = re.compile(r'[0-9a-f]{64}')
COMPONENTS = ('raijin-app', 'raijin-raikou-shin', 'raijin-raikou-sei',
              'raijin-raikou-ko', 'raijin-raikou-kai', 'raijin-transfer-worker', 'raijin-raikou-kei',
              'raijin-console-detailed-export')
STRATEGIES = dict(FULL_CONTROLLED_RESTART=COMPONENTS[:7], WEB_ONLY_ROLLING=COMPONENTS[:1],
    CONTROLLER_ONLY_ROLLING=COMPONENTS[1:2], RESTORE_WORKER_ROLLING=COMPONENTS[2:3],
    DISCOVERY_WORKER_ROLLING=COMPONENTS[3:4], AUDIT_WORKER_ROLLING=COMPONENTS[4:5],
    TRANSFER_WORKER_ROLLING=COMPONENTS[5:6])
MAX_IMAGES = 10000
MAX_REMOVALS = 20
MAX_FILE = 2 * 1024 * 1024


class Unsafe(RuntimeError):
    """Codes only: never expose subprocess stderr or the host environment."""


def image_id(value):
    if not isinstance(value, str):
        raise Unsafe('IMAGE_ID_INVALID')
    value = value.removeprefix('sha256:')
    if not IMAGE_ID.fullmatch(value):
        raise Unsafe('IMAGE_ID_INVALID')
    return value


def secure_root(root):
    root.mkdir(mode=0o700, parents=False, exist_ok=True)
    info = root.lstat()
    if not stat.S_ISDIR(info.st_mode) or info.st_uid != os.geteuid() or info.st_mode & 0o077:
        raise Unsafe('PRIVATE_DIRECTORY_UNSAFE')


def load(root, name, default=None):
    try:
        fd = os.open(root / name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    except FileNotFoundError:
        return default
    with os.fdopen(fd, 'r') as stream:
        info = os.fstat(stream.fileno())
        if (not stat.S_ISREG(info.st_mode) or info.st_uid != os.geteuid()
                or info.st_mode & 0o077 or info.st_size > MAX_FILE):
            raise Unsafe('PRIVATE_FILE_UNSAFE')
        try:
            return json.load(stream)
        except (ValueError, RecursionError):
            raise Unsafe('JOURNAL_INVALID') from None


def save(root, name, value):
    raw = json.dumps(value, separators=(',', ':'), allow_nan=False).encode()
    if len(raw) > MAX_FILE:
        raise Unsafe('JOURNAL_LIMIT')
    fd, temporary = tempfile.mkstemp(prefix='.retention-', dir=root)
    try:
        with os.fdopen(fd, 'wb') as stream:
            stream.write(raw)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary, root / name)
        directory = os.open(root, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(directory)
        finally:
            os.close(directory)
    finally:
        if os.path.exists(temporary):
            os.unlink(temporary)


@contextmanager
def update_lock(path=UPDATE_LOCK):
    """Reuse the updater's inherited fd9; never unlock that shared open fd."""
    fd = os.open(path, os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW, 0o640)
    try:
        own = os.fstat(fd)
        if not stat.S_ISREG(own.st_mode) or own.st_uid != os.geteuid() or own.st_mode & 0o022:
            raise Unsafe('UPDATE_LOCK_UNSAFE')
        lock_fd = fd
        try:
            inherited = os.fstat(9)
            if (inherited.st_dev, inherited.st_ino) == (own.st_dev, own.st_ino):
                lock_fd = 9
        except OSError:
            pass
        try:
            fcntl.flock(lock_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise Unsafe('UPDATE_LOCK_BUSY') from None
        yield
    finally:
        os.close(fd)  # fd9 stays held by the parent updater.


class Podman:
    def __init__(self, seconds=45):
        self.deadline = time.monotonic() + seconds

    def call(self, *args, json_output=True):
        remaining = self.deadline - time.monotonic()
        if remaining <= 0:
            raise Unsafe('RETENTION_DEADLINE')
        try:
            result = subprocess.run(['podman', *args], check=True, text=True,
                stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, timeout=min(10, remaining))
            if len(result.stdout) > 16 * 1024 * 1024:
                raise Unsafe('PODMAN_METADATA_LIMIT')
            return json.loads(result.stdout) if json_output else result.stdout
        except (subprocess.SubprocessError, ValueError):
            raise Unsafe('PODMAN_UNAVAILABLE') from None

    def containers(self):
        ids = self.call('ps', '--all', '--quiet', '--no-trunc', json_output=False).split()
        if len(ids) > 1024:
            raise Unsafe('CONTAINER_LIMIT')
        for identity in ids:
            image_id(identity)
        rows = self.call('container', 'inspect', *ids) if ids else []
        if not isinstance(rows, list) or len(rows) != len(ids):
            raise Unsafe('CONTAINER_METADATA_INVALID')
        values = {}
        for row in rows:
            name = row['Name'].removeprefix('/')
            if name in values or type(row['State']['Running']) is not bool:
                raise Unsafe('CONTAINER_METADATA_INVALID')
            values[name] = dict(image=image_id(row['Image']), running=row['State']['Running'])
        return values

    def images(self):
        rows = self.call('images', '--all', '--no-trunc', '--format=json')
        if not isinstance(rows, list) or len(rows) > MAX_IMAGES:
            raise Unsafe('IMAGE_INVENTORY_INVALID')
        values = {}
        for row in rows:
            identity = image_id(row['Id'])
            names = sorted(set((row.get('Names') or []) + (row.get('RepoTags') or [])))
            if not all(isinstance(name, str) for name in names):
                raise Unsafe('IMAGE_METADATA_INVALID')
            item = dict(id=identity, names=names, labels=row.get('Labels') or {},
                        parent=image_id(row['ParentId']) if row.get('ParentId') else None)
            if not isinstance(item['labels'], dict) or identity in values and values[identity] != item:
                raise Unsafe('IMAGE_METADATA_INVALID')
            values[identity] = item
        return values

    def inspect(self, reference):
        rows = self.call('image', 'inspect', reference)
        if not isinstance(rows, list) or len(rows) != 1:
            raise Unsafe('IMAGE_METADATA_INVALID')
        row = rows[0]
        return dict(id=image_id(row['Id']), names=sorted(set(row.get('RepoTags') or [])),
                    labels=row['Config'].get('Labels') or {},
                    parent=image_id(row['Parent']) if row.get('Parent') else None)


def journal(root):
    value = load(root, 'state.json')
    if value is None:
        return None
    if (not isinstance(value, dict) or type(value.get('protocol')) is not int or value['protocol'] != 1
            or not isinstance(value.get('baseline'), list) or len(value['baseline']) > MAX_IMAGES
            or not isinstance(value.get('history'), dict) or set(value['history']) - set(COMPONENTS)
            or not isinstance(value.get('owned'), dict) or len(value['owned']) > MAX_IMAGES):
        raise Unsafe('JOURNAL_INVALID')
    for identity in value['baseline']:
        image_id(identity)
    for history in value['history'].values():
        if not isinstance(history, list) or not 1 <= len(history) <= 11:
            raise Unsafe('JOURNAL_INVALID')
        for identity in history:
            image_id(identity)
    for identity, item in value['owned'].items():
        if not isinstance(item, dict):
            raise Unsafe('JOURNAL_INVALID')
        if image_id(identity) != item.get('id') or identity in value['baseline']:
            raise Unsafe('JOURNAL_INVALID')
        if (not isinstance(item.get('names'), list) or not all(isinstance(name, str) for name in item['names'])
                or not isinstance(item.get('labels'), dict)):
            raise Unsafe('JOURNAL_INVALID')
        if item.get('parent') is not None:
            image_id(item['parent'])
    return value


def report(root, state, **values):
    result = dict(protocol=1, state=state, recorded_at=time.time(), **values)
    save(root, 'report.json', result)
    return result


def prepare(root, podman, revision, request_id, strategy):
    value = journal(root)
    if value is not None:
        value['pending'] = None  # A failed new preparation cannot reuse an old authorization.
        save(root, 'state.json', value)
    images = podman.images()
    containers = podman.containers()
    selected = STRATEGIES[strategy]
    if strategy == 'FULL_CONTROLLED_RESTART' and 'raijin-raikou-kei' not in containers:
        # Additive first installation: old releases have no Kei baseline.
        # Completion STILL requires the new container at the validated revision.
        selected = tuple(name for name in selected if name != 'raijin-raikou-kei')
    if not all(name in containers and containers[name]['running'] for name in selected):
        raise Unsafe('RUNTIME_BASELINE_MISSING')
    if value is None:
        # ALL existing image IDs are grandfathered, even if someone had applied
        # our labels before deployment. Backlog cleanup is explicitly manual.
        value = dict(protocol=1, baseline=sorted(images), history={}, owned={})
    value['pending'] = dict(revision=revision, request_id=request_id, strategy=strategy,
        before={name: item['image'] for name, item in containers.items() if name in COMPONENTS})
    save(root, 'state.json', value)
    return report(root, 'PREPARED', baseline_images=len(value['baseline']), removed=0)


def eligible(item, protected, baseline):
    revision = item['labels'].get(REVISION_LABEL)
    return (item['id'] not in protected and item['id'] not in baseline
        and item['labels'].get(LABEL) == '1' and isinstance(revision, str)
        and SHA.fullmatch(revision) is not None
        and item['names'] == [f'{REPOSITORY}:{revision}'])


def lineage(images, identities):
    """Image parents, not filesystem layers; unknown ancestry blocks cleanup."""
    result, pending = set(), set(identities)
    while pending:
        identity = pending.pop()
        if identity in result:
            continue
        item = images.get(identity)
        if item is None:
            raise Unsafe('IMAGE_ANCESTRY_MISSING')
        result.add(identity)
        if item['parent']:
            pending.add(item['parent'])
    return result


def enroll_owned(value, images):
    """Remember new release ancestry BEFORE deleting roots, so bounded cleanup
    can resume orphan parents later. Never adopt a baseline/foreign tagged ID.
    """
    owned = {key: item for key, item in value['owned'].items() if key in images}
    baseline = set(value['baseline'])
    for item in images.values():
        if not eligible(item, set(), baseline):
            continue
        owned[item['id']] = item
        visited = {item['id']}
        parent = item['parent']
        while parent and parent not in baseline:
            if parent in visited:
                raise Unsafe('IMAGE_ANCESTRY_CYCLE')
            if len(visited) >= 128:
                raise Unsafe('IMAGE_ANCESTRY_LIMIT')
            visited.add(parent)
            ancestor = images.get(parent)
            if ancestor is None:
                raise Unsafe('IMAGE_ANCESTRY_MISSING')
            if ancestor['names']:
                break
            owned[parent] = ancestor
            parent = ancestor['parent']
    value['owned'] = owned


def owned_candidate(item, owned, baseline):
    original = owned.get(item['id'])
    if not original or item['id'] in baseline or item != original:
        return False
    return not item['names'] or eligible(item, set(), baseline)


def candidates_for(images, value, protected):
    baseline = set(value['baseline'])
    protected = set(protected) | (baseline & set(images))
    # An unrelated image with no container can still reference a parent.
    protected.update(key for key, item in images.items()
                     if not owned_candidate(item, value['owned'], baseline))
    protected = lineage(images, protected)
    candidates = {key: item for key, item in images.items()
                  if key not in protected and owned_candidate(item, value['owned'], baseline)}
    ordered, depth = [], 0
    while candidates:
        depth += 1
        if depth > 128:
            raise Unsafe('IMAGE_ANCESTRY_LIMIT')
        parents = {item['parent'] for item in candidates.values()}
        leaves = sorted(set(candidates) - parents)
        if not leaves:
            raise Unsafe('IMAGE_ANCESTRY_CYCLE')
        ordered.extend(candidates.pop(key) for key in leaves)
    return ordered


def complete(root, podman, revision, request_id, keep=2):
    value = journal(root)
    pending = value and value.get('pending')
    if (not isinstance(pending, dict) or pending.get('revision') != revision
            or pending.get('request_id') != request_id or pending.get('strategy') not in STRATEGIES):
        raise Unsafe('SUCCESS_WITHOUT_PREPARATION')
    before = pending.get('before')
    if not isinstance(before, dict) or set(before) - set(COMPONENTS):
        raise Unsafe('JOURNAL_INVALID')
    for identity in before.values():
        image_id(identity)
    containers = podman.containers()
    target = podman.inspect(f'{REPOSITORY}:{revision}')
    selected = STRATEGIES[pending['strategy']]
    full = pending['strategy'] == 'FULL_CONTROLLED_RESTART'
    if full and COMPONENTS[-1] in containers:
        selected = (*selected, COMPONENTS[-1])
    if (not all(name in containers and containers[name]['running']
            and containers[name]['image'] == target['id'] for name in selected)
            or any(not full and name not in selected and (name not in containers or containers[name]['image'] != identity)
                for name, identity in before.items())):
        raise Unsafe('VALIDATED_RUNTIME_CHANGED')
    for name in COMPONENTS:
        if name in containers:
            old = value['history'].get(name, [])
            if not old and before.get(name) in value['baseline']:
                old = [before[name]]  # Grandfather the initial deployed baseline only.
            if name not in selected:
                if old:
                    value['history'][name] = old
                continue  # A web-only gate is not proof of a new worker image.
            values = [containers[name]['image'], *old]
            value['history'][name] = list(dict.fromkeys(values))[:keep + 1]
    value['pending'] = None
    images = podman.images()
    enroll_owned(value, images)
    save(root, 'state.json', value)  # Commit rollback pins BEFORE any removal.
    protected = {identity for history in value['history'].values() for identity in history}
    protected.update(item['image'] for item in containers.values())
    protected.update(before.values())  # Keep this operation's actual rollback, even if externally installed.
    protected.add(target['id'])
    candidates = candidates_for(images, value, protected)
    summary = dict(candidates=len(candidates), removed=0, deferred=max(0, len(candidates)-MAX_REMOVALS),
                   keep_previous=keep, baseline_images=len(value['baseline']))
    report(root, 'CLEANING', **summary)
    try:
        if candidates and '--no-prune' not in podman.call('image', 'rm', '--help', json_output=False):
            summary['deferred'] = summary['candidates']
            return report(root, 'WARNING', code='PODMAN_NO_PRUNE_UNSUPPORTED', **summary)
        for candidate in candidates[:MAX_REMOVALS]:
            # Revalidate ALL containers (including stopped/unrelated containers),
            # identity, ownership and aliases immediately before each exact tag.
            protected.update(item['image'] for item in podman.containers().values())
            latest = podman.images()
            allowed = {item['id'] for item in candidates_for(latest, value, protected)}
            reference = candidate['names'][0] if candidate['names'] else candidate['id']
            fresh = podman.inspect(reference)
            if fresh != candidate or fresh['id'] not in allowed:
                summary['deferred'] += 1
                continue
            podman.call('image', 'rm', '--no-prune', reference, json_output=False)
            summary['removed'] += 1
            report(root, 'CLEANING', **summary)
    except Unsafe as error:
        summary['deferred'] = summary['candidates'] - summary['removed']
        return report(root, 'WARNING', code=str(error), **summary)
    return report(root, 'SUCCEEDED', **summary)


def public_status(root=ROOT):
    if root.exists() or root.is_symlink():
        secure_root(root)
    value = load(root, 'report.json', dict(state='NOT_INITIALIZED'))
    allowed = ('protocol', 'state', 'recorded_at', 'code', 'candidates', 'removed', 'deferred',
               'keep_previous', 'baseline_images')
    if not isinstance(value, dict):
        raise Unsafe('REPORT_INVALID')
    return {key: value[key] for key in allowed if key in value}


def require_root():
    if os.geteuid() != 0:
        raise Unsafe('ROOT_REQUIRED')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('action', choices=('prepare', 'success', 'status'))
    parser.add_argument('--revision')
    parser.add_argument('--request-id', default='')
    parser.add_argument('--strategy', choices=STRATEGIES, default='FULL_CONTROLLED_RESTART')
    parser.add_argument('--keep-previous', type=int, default=2)
    args = parser.parse_args()
    held = False
    try:
        require_root()
        if args.action == 'status':
            value = public_status()
        else:
            if (not args.revision or not SHA.fullmatch(args.revision)
                    or args.request_id and not re.fullmatch('[0-9a-f]{32}', args.request_id)
                    or not 2 <= args.keep_previous <= 10):
                raise Unsafe('POLICY_INVALID')
            with update_lock(UPDATE_LOCK):
                secure_root(ROOT)
                held = True
                podman = Podman()
                if args.action == 'prepare':
                    value = prepare(ROOT, podman, args.revision, args.request_id, args.strategy)
                else:
                    value = complete(ROOT, podman, args.revision, args.request_id, args.keep_previous)
        print(json.dumps(value, separators=(',', ':')))
        return 0
    except Exception as error:
        code = str(error) if isinstance(error, Unsafe) else 'RETENTION_UNAVAILABLE'
        if held:
            try:
                with update_lock(UPDATE_LOCK):
                    report(ROOT, 'WARNING', code=code)
            except Exception:
                pass
        print(json.dumps(dict(state='WARNING', code=code)))
        return 1


if __name__ == '__main__':
    raise SystemExit(main())
