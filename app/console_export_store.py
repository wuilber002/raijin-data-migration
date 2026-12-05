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
