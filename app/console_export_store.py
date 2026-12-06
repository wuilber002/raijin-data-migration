"""Private, bounded, durable parts for generated exports (not canonical evidence).

This store does NOT admit a snapshot, authorize HTTP, schedule jobs or certify
input consistency. Its future DB caller must persist part hashes/checkpoints,
hold the job's logical lease, and fence readers/retention before deletion.
No environment/path is selected and no directory is initialized on import.

One write/read handles at most PART_BYTES. Publication is no-replace, fsynced
and idempotent. A nonblocking per-job OS lock protects deterministic temporary
names even after a process dies; a retry can reclaim only that exact temporary.
Operations stay relative to pinned directory descriptors and refuse symlinks.
"""
from contextlib import contextmanager
from dataclasses import dataclass
import errno
import fcntl
from functools import wraps
import hashlib
import os
from pathlib import Path
import re
import stat

# The encoder emits small fragments; a producer may pack them up to this cap.
# One filesystem file per quote/8-KiB fragment would exhaust inodes on large
# inventories. This remains a fixed byte bound, not an unbounded whole CSV.
PART_BYTES = 1024 * 1024
MARKER = b'RAIJIN_GENERATED_EXPORT_STORE_V1\n'
ROOT_MARKER = '.raijin-generated-exports'
JOB_MARKER = '.job'
IDENTITY_MARKER = '.identity'
DIRECTORY_FLAGS = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW | os.O_CLOEXEC
READ_FLAGS = os.O_RDONLY | os.O_NOFOLLOW | os.O_CLOEXEC | os.O_NONBLOCK
CREATE_FLAGS = os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW | os.O_CLOEXEC


class Unavailable(ValueError):
    """Stable non-sensitive diagnostics; never return filesystem paths/bodies."""


class Busy(Unavailable):
    pass


def _safe_errors(function):
    @wraps(function)
    def invoke(*args, **kwargs):
        try:
            return function(*args, **kwargs)
        except OSError as error:
            code = ('EXPORT_STORE_UNSAFE_ENTRY' if error.errno in (errno.ELOOP, errno.ENOTDIR)
                    else 'EXPORT_STORE_MISSING' if error.errno == errno.ENOENT else 'EXPORT_STORE_IO')
            raise Unavailable(code) from None
    return invoke


def _id(value):
    if type(value) is not str or re.fullmatch('[0-9a-f]{32}', value) is None:
        raise Unavailable('EXPORT_JOB_ID_INVALID')
    return value


def _ordinal(value):
    if type(value) is not int or not 0 <= value < 2**63:
        raise Unavailable('EXPORT_PART_ORDINAL_INVALID')
    return f'{value:020d}'


def _digest(value):
    if type(value) is not str or re.fullmatch('[0-9a-f]{64}', value) is None:
        raise Unavailable('EXPORT_PART_HASH_INVALID')
    return value


def _directory(fd):
    info = os.fstat(fd)
    if not stat.S_ISDIR(info.st_mode) or info.st_uid != os.geteuid() or info.st_mode & 0o077:
        raise Unavailable('EXPORT_DIRECTORY_NOT_PRIVATE')


def _regular(info, maximum):
    if (not stat.S_ISREG(info.st_mode) or info.st_uid != os.geteuid()
            or info.st_mode & 0o077 or not 0 <= info.st_size <= maximum):
        raise Unavailable('EXPORT_FILE_INCOMPATIBLE')


def _read(fd, name, maximum):
    child = os.open(name, READ_FLAGS, dir_fd=fd)
    try:
        before = os.fstat(child)
        _regular(before, maximum)
        if before.st_mode & 0o222:
            raise Unavailable('EXPORT_FILE_NOT_IMMUTABLE')
        body = bytearray()
        while len(body) <= maximum:
            fragment = os.read(child, maximum + 1 - len(body))
            if not fragment:
                break
            body.extend(fragment)
        after = os.fstat(child)
        signature = lambda value: (value.st_dev, value.st_ino, value.st_size,
                                   value.st_mtime_ns, value.st_ctime_ns)
        if len(body) != before.st_size or signature(before) != signature(after):
            raise Unavailable('EXPORT_FILE_CHANGED')
        return bytes(body)
    finally:
        os.close(child)


def _create(fd, name, body):
    child = os.open(name, CREATE_FLAGS, 0o600, dir_fd=fd)
    try:
        remaining = memoryview(body)
        while remaining:
            count = os.write(child, remaining)
            if count <= 0:
                raise Unavailable('EXPORT_FILE_WRITE_INCOMPLETE')
            remaining = remaining[count:]
        os.fchmod(child, 0o400)
        os.fsync(child)
    finally:
        os.close(child)


def _marker(fd, name, expected):
    if _read(fd, name, len(expected)) != expected:
        raise Unavailable('EXPORT_STORE_MARKER_INCOMPATIBLE')


def _clear_pending(fd, name, maximum):
    try:
        info = os.stat(name, dir_fd=fd, follow_symlinks=False)
    except FileNotFoundError:
        return False
    _regular(info, maximum)
    os.unlink(name, dir_fd=fd)
    return True


def _install_marker(fd, name, expected):
    # A crash before publishing the marker may leave ONLY its deterministic
    # private temporary. Never adopt a directory containing any other entry.
    pending = name + '.pending'
    with os.scandir(fd) as entries:
        for _ in range(2):
            entry = next(entries, None)
            if entry is None:
                break
            if entry.name != pending:
                raise Unavailable('EXPORT_DIRECTORY_UNRECOGNIZED')
    _clear_pending(fd, pending, len(expected))
    try:
        _create(fd, pending, expected)
        try:
            os.link(pending, name, src_dir_fd=fd, dst_dir_fd=fd, follow_symlinks=False)
        except FileExistsError:
            _marker(fd, name, expected)
    finally:
        try:
            os.unlink(pending, dir_fd=fd)
        except FileNotFoundError:
            pass
    os.fsync(fd)


@dataclass(frozen=True)
class Part:
    ordinal: int
    size_bytes: int
    sha256: str


class PinnedReader:
    """All parts stay on the inode protected by the shared job lock."""
    def __init__(self, fd, job):
        self.fd, self.job = fd, job

    @_safe_errors
    def read_part(self, job, part):
        if self.fd is None or _id(job) != self.job:
            raise Unavailable('EXPORT_DOWNLOAD_CLOSED')
        if not isinstance(part, Part) or type(part.size_bytes) is not int or not 0 < part.size_bytes <= PART_BYTES:
            raise Unavailable('EXPORT_PART_DESCRIPTOR_INVALID')
        _digest(part.sha256)
        body = _read(self.fd, _ordinal(part.ordinal)+'.part', PART_BYTES)
        if len(body) != part.size_bytes or hashlib.sha256(body).hexdigest() != part.sha256:
            raise Unavailable('EXPORT_PART_INTEGRITY')
        return body


class Store:
    def __init__(self, root):
        # Configuration only. In particular a GET cannot create a directory by
        # constructing a Store. Runtime wiring must supply its dedicated mount.
        try:
            self.root = Path(root)
        except TypeError:
            raise Unavailable('EXPORT_STORE_CONFIG_PATH_INVALID') from None
        if (not self.root.is_absolute() or not self.root.name or '..' in self.root.parts
                or '\x00' in str(self.root)):
            raise Unavailable('EXPORT_STORE_CONFIG_PATH_INVALID')

    @contextmanager
    def _parent(self):
        # Do not let an intermediate symlink turn initialization into a write
        # outside the configured tree. Keep the actual parent pinned too.
        fd = os.open('/', DIRECTORY_FLAGS)
        try:
            for component in self.root.parts[1:-1]:
                child = os.open(component, DIRECTORY_FLAGS, dir_fd=fd)
                os.close(fd)
                fd = child
            yield fd
        finally:
            os.close(fd)

    @contextmanager
    def _root(self):
        with self._parent() as parent:
            fd = os.open(self.root.name, DIRECTORY_FLAGS, dir_fd=parent)
            try:
                _directory(fd)
                _marker(fd, ROOT_MARKER, MARKER)
                yield fd
            finally:
                os.close(fd)

    @_safe_errors
    def available_bytes(self):
        """Writer-side O(1) headroom probe on the verified private mount."""
        with self._root() as fd:
            space = os.fstatvfs(fd)
            return space.f_bavail * space.f_frsize

    @_safe_errors
    def bind_identity(self, identity):
        """Explicit private-store setup, never migration/startup/reader work."""
        expected = (_id(identity)+'\n').encode('ascii')
        with self._root() as fd:
            try:
                _marker(fd, IDENTITY_MARKER, expected)
                _clear_pending(fd, IDENTITY_MARKER+'.pending', len(expected))
                os.fsync(fd)
                return
            except FileNotFoundError:
                pass
            pending = IDENTITY_MARKER+'.pending'
            _clear_pending(fd, pending, len(expected))
            _create(fd, pending, expected)
            try:
                try:
                    os.link(pending, IDENTITY_MARKER, src_dir_fd=fd, dst_dir_fd=fd, follow_symlinks=False)
                except FileExistsError:
                    _marker(fd, IDENTITY_MARKER, expected)
            finally:
                _clear_pending(fd, pending, len(expected))
            os.fsync(fd)

    @_safe_errors
    def verify_identity(self, identity):
        with self._root() as fd:
            _marker(fd, IDENTITY_MARKER, (_id(identity)+'\n').encode('ascii'))

    @contextmanager
    def _existing_lock(self, fd, *, shared=False):
        lock = os.open('.writer', READ_FLAGS, dir_fd=fd)
        try:
            _regular(os.fstat(lock), 0)
            try:
                fcntl.flock(lock, (fcntl.LOCK_SH if shared else fcntl.LOCK_EX)|fcntl.LOCK_NB)
            except BlockingIOError:
                raise Busy('EXPORT_JOB_READERS_BUSY') from None
            try:
                yield
            finally:
                fcntl.flock(lock, fcntl.LOCK_UN)
        finally:
            os.close(lock)

    @contextmanager
    def reader(self, job, identity):
        """A real shared flock survives slow clients beyond metadata TTL."""
        self.verify_identity(identity)
        pinned = None
        try:
            with self._job(job) as fd, self._existing_lock(fd, shared=True):
                pinned = PinnedReader(fd, _id(job))
                try:
                    yield pinned
                finally:
                    pinned.fd = None
        except OSError as error:
            code = 'EXPORT_STORE_MISSING' if error.errno == errno.ENOENT else 'EXPORT_STORE_IO'
            raise Unavailable(code) from None

    @_safe_errors
    def probe_idle(self, job, identity):
        """No mutation. False means a reader/writer process is still alive."""
        self.verify_identity(identity)
        with self._root() as root:
            try:
                fd = os.open(_id(job), DIRECTORY_FLAGS, dir_fd=root)
            except FileNotFoundError:
                return True
            try:
                _directory(fd)
                _marker(fd, JOB_MARKER, (job+'\n').encode('ascii'))
                try:
                    with self._existing_lock(fd):
                        return True
                except Busy:
                    return False
                except FileNotFoundError:
                    # An admitted writer may have created only the marker and
                    # then failed its verifier BEFORE its first write_part.
                    # No reader can hold a missing lock in this recognized
                    # empty namespace. Never extend this to orphan/foreign parts.
                    self._empty_entries(fd, job, marker_required=True)
                    return True
            finally:
                os.close(fd)

    @_safe_errors
    def job_absent(self, job, identity):
        self.verify_identity(identity)
        with self._root() as root:
            try:
                os.stat(_id(job), dir_fd=root, follow_symlinks=False)
            except FileNotFoundError:
                return True
            return False

    @_safe_errors
    def cleanup_part(self, job, part, identity):
        """Terminal SQL intent required. Includes its exact incomplete temp."""
        if not isinstance(part, Part) or type(part.size_bytes) is not int or not 0 < part.size_bytes <= PART_BYTES:
            raise Unavailable('EXPORT_PART_DESCRIPTOR_INVALID')
        _digest(part.sha256)
        name = _ordinal(part.ordinal)
        self.verify_identity(identity)
        if self.job_absent(job, identity):
            return
        # Recover only this generated marker's deterministic initialization;
        # no unrecognized directory is adopted by create_job.
        self.create_job(job)
        with self._job(job) as fd, self._writer(fd):
            try:
                body = _read(fd, name+'.part', PART_BYTES)
            except FileNotFoundError:
                body = None
            if body is not None and (len(body) != part.size_bytes or hashlib.sha256(body).hexdigest() != part.sha256):
                raise Unavailable('EXPORT_PART_INTEGRITY')
            try:
                pending = os.stat(name+'.pending', dir_fd=fd, follow_symlinks=False)
            except FileNotFoundError:
                pending = None
            if pending is not None:
                _regular(pending, part.size_bytes)
            if body is not None:
                os.unlink(name+'.part', dir_fd=fd)
            if pending is not None:
                os.unlink(name+'.pending', dir_fd=fd)
            os.fsync(fd)

    def _empty_entries(self, fd, job, *, marker_required):
        allowed = {JOB_MARKER, JOB_MARKER+'.pending', '.writer'}
        with os.scandir(fd) as entries:
            values = []
            for _ in range(4):
                entry = next(entries, None)
                if entry is None:
                    break
                if entry.name not in allowed:
                    raise Unavailable('EXPORT_DIRECTORY_UNRECOGNIZED')
                values.append(entry.name)
        for name in values:
            info = os.stat(name, dir_fd=fd, follow_symlinks=False)
            _regular(info, 0 if name == '.writer' else 33)
            if name == JOB_MARKER:
                _marker(fd, name, (job+'\n').encode('ascii'))
        if marker_required and JOB_MARKER not in values:
            raise Unavailable('EXPORT_STORE_MARKER_INCOMPATIBLE')
        return values

    @_safe_errors
    def validate_empty_job(self, job, identity):
        """Read-only prerequisite to a COMMITTED directory-removal intent."""
        self.verify_identity(identity)
        if self.job_absent(job, identity):
            return
        with self._job(job) as fd:
            self._empty_entries(fd, job, marker_required=True)
            try:
                with self._existing_lock(fd):
                    pass
            except FileNotFoundError:
                pass  # No part was ever published; admission is already fenced.

    @_safe_errors
    def remove_empty_job(self, job, identity):
        """Only AFTER the caller committed directory-removal authorization.

        Marker/lock removal is restartable: that durable stage authorizes the
        same exact generated directory if a crash left its marker absent.
        Unknown entries, symlinks, different ownership or identity fail closed.
        """
        self.verify_identity(identity)
        with self._root() as root:
            try:
                fd = os.open(_id(job), DIRECTORY_FLAGS, dir_fd=root)
            except FileNotFoundError:
                return
            try:
                _directory(fd)
                values = self._empty_entries(fd, job, marker_required=False)
                if '.writer' in values:
                    with self._existing_lock(fd):
                        for name in values:
                            os.unlink(name, dir_fd=fd)
                        os.fsync(fd)
                else:
                    for name in values:
                        os.unlink(name, dir_fd=fd)
                    os.fsync(fd)
            finally:
                os.close(fd)
            os.rmdir(job, dir_fd=root)
            os.fsync(root)

    @_safe_errors
    def initialize(self):
        """Explicit deployment/writer operation, only a new/empty private root."""
        with self._parent() as parent:
            try:
                os.mkdir(self.root.name, mode=0o700, dir_fd=parent)
            except FileExistsError:
                pass
            fd = os.open(self.root.name, DIRECTORY_FLAGS, dir_fd=parent)
            try:
                _directory(fd)
                try:
                    _marker(fd, ROOT_MARKER, MARKER)
                except FileNotFoundError:
                    _install_marker(fd, ROOT_MARKER, MARKER)
                else:
                    if _clear_pending(fd, ROOT_MARKER+'.pending', len(MARKER)):
                        os.fsync(fd)
            finally:
                os.close(fd)
            os.fsync(parent)

    @contextmanager
    def _job(self, job):
        job = _id(job)
        with self._root() as root:
            fd = os.open(job, DIRECTORY_FLAGS, dir_fd=root)
            try:
                _directory(fd)
                _marker(fd, JOB_MARKER, (job + '\n').encode('ascii'))
                yield fd
            finally:
                os.close(fd)

    @_safe_errors
    def create_job(self, job):
        """Create only the exact generated namespace; no reader calls this."""
        job = _id(job)
        with self._root() as root:
            try:
                os.mkdir(job, mode=0o700, dir_fd=root)
            except FileExistsError:
                pass
            fd = os.open(job, DIRECTORY_FLAGS, dir_fd=root)
            try:
                _directory(fd)
                expected = (job + '\n').encode('ascii')
                try:
                    _marker(fd, JOB_MARKER, expected)
                except FileNotFoundError:
                    _install_marker(fd, JOB_MARKER, expected)
                else:
                    if _clear_pending(fd, JOB_MARKER+'.pending', len(expected)):
                        os.fsync(fd)
                os.fsync(root)
            finally:
                os.close(fd)

    @contextmanager
    def _writer(self, fd):
        lock = os.open('.writer', os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW | os.O_CLOEXEC | os.O_NONBLOCK,
                       0o600, dir_fd=fd)
        try:
            _regular(os.fstat(lock), 0)
            try:
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                raise Busy('EXPORT_JOB_WRITER_BUSY') from None
            try:
                yield
            finally:
                fcntl.flock(lock, fcntl.LOCK_UN)
        finally:
            os.close(lock)

    @_safe_errors
    def create_empty_job(self, job, identity):
        """Explicit admitted writer only; empty files still need reader fencing.

        No synthetic zero-byte part and no adoption of unjournaled entries.
        The caller must already own the committed job/attempt authorization.
        """
        self.verify_identity(identity)
        self.create_job(job)
        with self._job(job) as fd, self._writer(fd):
            self._empty_entries(fd, job, marker_required=True)
            os.fsync(fd)

    def _pending(self, fd, name):
        return _clear_pending(fd, name, PART_BYTES)

    @_safe_errors
    def write_part(self, job, ordinal, body):
        """Already encoded bytes only. A conflicting published part is sacred."""
        number = _ordinal(ordinal)
        if type(body) is not bytes or not 0 < len(body) <= PART_BYTES:
            raise Unavailable('EXPORT_PART_SIZE_INVALID')
        digest = hashlib.sha256(body).hexdigest()
        name, pending = number + '.part', number + '.pending'
        with self._job(job) as fd, self._writer(fd):
            try:
                old = _read(fd, name, PART_BYTES)
            except FileNotFoundError:
                old = None
            if old is not None:
                if old != body:
                    raise Unavailable('EXPORT_PART_CONFLICT')
                self._pending(fd, pending)
                os.fsync(fd)
                return Part(ordinal, len(body), digest)
            self._pending(fd, pending)
            try:
                _create(fd, pending, body)
                try:
                    os.link(pending, name, src_dir_fd=fd, dst_dir_fd=fd, follow_symlinks=False)
                except FileExistsError:
                    if _read(fd, name, PART_BYTES) != body:
                        raise Unavailable('EXPORT_PART_CONFLICT')
            finally:
                self._pending(fd, pending)
            os.fsync(fd)
        return Part(ordinal, len(body), digest)

    @_safe_errors
    def read_part(self, job, part):
        """Bounded immutable read; the DB supplies the committed expected hash."""
        if (not isinstance(part, Part) or type(part.size_bytes) is not int
                or not 0 < part.size_bytes <= PART_BYTES):
            raise Unavailable('EXPORT_PART_DESCRIPTOR_INVALID')
        name = _ordinal(part.ordinal) + '.part'
        _digest(part.sha256)
        with self._job(job) as fd:
            body = _read(fd, name, PART_BYTES)
        if len(body) != part.size_bytes or hashlib.sha256(body).hexdigest() != part.sha256:
            raise Unavailable('EXPORT_PART_INTEGRITY')
        return body

    @_safe_errors
    def delete_part(self, job, part):
        """Exact derived part only. Caller must first own a retention checkpoint.

        Never traverse a tree, trust a supplied pathname, delete a directory,
        remove an unknown/corrupt part, or touch canonical archive evidence.
        """
        if not isinstance(part, Part):
            raise Unavailable('EXPORT_PART_DESCRIPTOR_INVALID')
        name = _ordinal(part.ordinal) + '.part'
        _digest(part.sha256)
        if type(part.size_bytes) is not int or not 0 < part.size_bytes <= PART_BYTES:
            raise Unavailable('EXPORT_PART_DESCRIPTOR_INVALID')
        with self._job(job) as fd, self._writer(fd):
            try:
                body = _read(fd, name, PART_BYTES)
            except FileNotFoundError:
                return False
            if len(body) != part.size_bytes or hashlib.sha256(body).hexdigest() != part.sha256:
                raise Unavailable('EXPORT_PART_INTEGRITY')
            os.unlink(name, dir_fd=fd)
            os.fsync(fd)
            return True
