"""Explicit local deployment of generated-export storage, never enrollment.

Only initialize() writes. check() is read-only, with no database/provider or
application startup import. A private pending key precedes store identity;
only the verified store permits final key publication. Retry reuses that key.
An existing final key NEVER authorizes reinitializing a missing mount. No overwrite, rotation, adoption
of legacy data, or automatic repair of a missing mounted identity is offered.
"""
from contextlib import contextmanager
import fcntl
import json
import os
import secrets
from uuid import uuid4

from app import console_export_store as files, console_export_runtime as runtime


def _paths(store_path, key_path):
    store, key = files.Store(store_path), files.Store(key_path).root
    if key == store.root or store.root in key.parents or key in store.root.parents:
        raise files.Unavailable('EXPORT_SETUP_PATHS_OVERLAP')
    return store, key


@contextmanager
def _setup_lock(key):
    # Keep this inode: unlinking after unlock could let two initializers hold
    # different locks. The private key parent must already exist explicitly.
    with files.Store(key)._parent() as parent:
        info = os.fstat(parent)
        if info.st_uid != os.geteuid() or info.st_mode & 0o022:
            raise files.Unavailable('EXPORT_SETUP_KEY_PARENT_UNSAFE')
        lock = os.open(key.name+'.setup-lock', files.READ_FLAGS|os.O_CREAT, 0o600, dir_fd=parent)
        try:
            files._regular(os.fstat(lock), 0)
            try:
                fcntl.flock(lock, fcntl.LOCK_EX|fcntl.LOCK_NB)
            except BlockingIOError:
                raise files.Busy('EXPORT_SETUP_BUSY') from None
            os.fsync(parent)
            yield parent
        finally:
            os.close(lock)


def _fresh(store):
    """Refuse to generate new keys for any existing nonempty/unsafe store."""
    with store._parent() as parent:
        try:
            fd = os.open(store.root.name, files.DIRECTORY_FLAGS, dir_fd=parent)
        except FileNotFoundError:
            return
        try:
            files._directory(fd)
            with os.scandir(fd) as entries:
                if next(entries, None) is not None:
                    raise files.Unavailable('EXPORT_SETUP_STORE_NOT_EMPTY')
        finally:
            os.close(fd)


def _bind_empty(store, identity):
    """Only the durable pending key from explicit setup may resume this step."""
    with store._root() as root:
        try:
            files._marker(root, files.IDENTITY_MARKER, (identity+'\n').encode('ascii'))
            return  # Idempotent existing deployment, including retained jobs.
        except FileNotFoundError:
            pass
        allowed = {files.ROOT_MARKER, files.IDENTITY_MARKER+'.pending'}
        with os.scandir(root) as entries:
            for _ in range(3):
                entry = next(entries, None)
                if entry is None:
                    break
                if entry.name not in allowed:
                    raise files.Unavailable('EXPORT_SETUP_LEGACY_STORE_NOT_ADOPTED')
    store.bind_identity(identity)


def _probe(config):
    if config.storage_identity is None:
        raise files.Unavailable('EXPORT_SETUP_LEGACY_KEY_NOT_ADOPTED')
    config.store.verify_identity(config.storage_identity)
    # Capacity is artifact-mount only, not PostgreSQL storage telemetry.
    return dict(protocol=2, storage_identity=config.storage_identity,
        signing_generation=config.signing_generation, binding=config.binding,
        available_bytes=config.store.available_bytes(), database_touched=False)


@files._safe_errors
def check(store_path, key_path):
    """No setup lock, creation, chmod, DB, or runtime process-cache mutation."""
    store, key = _paths(store_path, key_path)
    return _probe(runtime.read_config(store.root, key))


@files._safe_errors
def initialize(store_path, key_path):
    """Admitted CLI setup only. Parents must exist; never recursively create."""
    store, key = _paths(store_path, key_path)
    with _setup_lock(key) as parent:
        try:
            os.stat(key.name, dir_fd=parent, follow_symlinks=False)
        except FileNotFoundError:
            pending = key.name+'.pending'
            try:
                os.stat(pending, dir_fd=parent, follow_symlinks=False)
            except FileNotFoundError:
                _fresh(store)
                value = dict(protocol=2, generation=uuid4().hex, key=secrets.token_hex(32), storage_identity=uuid4().hex)
                body = json.dumps(value, sort_keys=True, separators=(',', ':')).encode('ascii')+b'\n'
                files._create(parent, pending, body)
                os.fsync(parent)
            # Invalid/incomplete pending key is preserved for review, never
            # replaced: it might be the only signing identity after a crash.
            config = runtime.read_config(store.root, key.with_name(pending))
            if config.storage_identity is None:
                raise files.Unavailable('EXPORT_SETUP_LEGACY_KEY_NOT_ADOPTED')
            store.initialize()
            _bind_empty(store, config.storage_identity)
            result = _probe(config)
            # No replace, even if an unrelated administrator races this lock.
            os.link(pending, key.name, src_dir_fd=parent, dst_dir_fd=parent, follow_symlinks=False)
            os.fsync(parent)
            os.unlink(pending, dir_fd=parent)
            os.fsync(parent)
            return result
        config = runtime.read_config(store.root, key)
        if config.storage_identity is None:
            raise files.Unavailable('EXPORT_SETUP_LEGACY_KEY_NOT_ADOPTED')
        result = _probe(config)  # No recreation after mount loss/substitution.
        pending = key.name+'.pending'
        try:
            # Crash after final link but before removing its own pending name.
            final_bytes = files._read(parent, key.name, 512)
            pending_bytes = files._read(parent, pending, 512)
        except FileNotFoundError:
            pass
        else:
            if pending_bytes != final_bytes:
                raise files.Unavailable('EXPORT_SETUP_PENDING_KEY_MISMATCH')
            os.unlink(pending, dir_fd=parent)
            os.fsync(parent)
        return result
