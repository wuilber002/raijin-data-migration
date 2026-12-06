"""Private generated parts only; no cloud, DB, deployed paths or raw snapshots."""
import hashlib
import multiprocessing
import os
import stat
import time

import pytest

from app import console_export_store as files

JOB='a'*32


@pytest.fixture
def store(tmp_path):
    result=files.Store(tmp_path/'generated')
    result.initialize();result.create_job(JOB)
    return result


def path(store,ordinal=0,suffix='.part'):
    return store.root/JOB/(f'{ordinal:020d}'+suffix)


def test_constructor_reads_never_initialize_and_explicit_setup_is_idempotent(tmp_path):
    store=files.Store(tmp_path/'generated')
    assert not store.root.exists()
    with pytest.raises(files.Unavailable,match='MISSING'):
        store.read_part(JOB,files.Part(0,1,hashlib.sha256(b'x').hexdigest()))
    assert not store.root.exists()
    store.initialize();store.initialize();store.create_job(JOB);store.create_job(JOB)
    assert stat.S_IMODE(store.root.stat().st_mode)==0o700
    assert stat.S_IMODE((store.root/JOB).stat().st_mode)==0o700
    assert (store.root/files.ROOT_MARKER).read_bytes()==files.MARKER
    assert stat.S_IMODE((store.root/files.ROOT_MARKER).stat().st_mode)==0o400


def test_existing_unmarked_data_is_never_adopted_or_changed(tmp_path):
    root=tmp_path/'existing';root.mkdir(mode=0o700)
    original=root/'important.txt';original.write_bytes(b'preserve')
    with pytest.raises(files.Unavailable,match='UNRECOGNIZED'):files.Store(root).initialize()
    assert original.read_bytes()==b'preserve'
    assert list(root.iterdir())==[original]


def test_idle_probe_accepts_marker_only_before_first_write_but_never_foreign_files(store):
    identity='e'*32
    store.bind_identity(identity)
    assert not (store.root/JOB/'.writer').exists()
    assert store.probe_idle(JOB,identity)
    foreign=store.root/JOB/'unknown'
    foreign.write_bytes(b'preserve')
    with pytest.raises(files.Unavailable,match='DIRECTORY_UNRECOGNIZED'):
        store.probe_idle(JOB,identity)
    assert foreign.read_bytes()==b'preserve' and not (store.root/JOB/'.writer').exists()


def test_public_root_is_not_silently_chmodded(tmp_path):
    root=tmp_path/'public';root.mkdir(mode=0o755)
    with pytest.raises(files.Unavailable,match='NOT_PRIVATE'):files.Store(root).initialize()
    assert stat.S_IMODE(root.stat().st_mode)==0o755
    assert list(root.iterdir())==[]


def test_symlink_root_is_not_followed(tmp_path):
    outside=tmp_path/'outside';outside.mkdir(mode=0o700)
    original=outside/'important';original.write_bytes(b'preserve')
    root=tmp_path/'link';root.symlink_to(outside,target_is_directory=True)
    with pytest.raises(files.Unavailable,match='UNSAFE_ENTRY'):files.Store(root).initialize()
    assert list(outside.iterdir())==[original] and original.read_bytes()==b'preserve'


def test_symlink_parent_cannot_create_a_store_outside_its_tree(tmp_path):
    outside=tmp_path/'outside';outside.mkdir(mode=0o700)
    alias=tmp_path/'alias';alias.symlink_to(outside,target_is_directory=True)
    with pytest.raises(files.Unavailable,match='UNSAFE_ENTRY'):files.Store(alias/'generated').initialize()
    assert list(outside.iterdir())==[]


@pytest.mark.parametrize('root',['/','relative/export','/tmp/../generated','/tmp/bad\x00path',None,False])
def test_invalid_store_configuration_performs_no_io(root):
    with pytest.raises(files.Unavailable,match='CONFIG_PATH'):files.Store(root)


@pytest.mark.parametrize('job',[None,False,1,'','A'*32,'../'+'a'*32,'a'*31,'a'*33,'a/'*16])
def test_invalid_job_does_not_touch_any_entry(store,job):
    before=list(store.root.iterdir())
    with pytest.raises(files.Unavailable,match='JOB_ID'):store.create_job(job)
    assert list(store.root.iterdir())==before


@pytest.mark.parametrize('ordinal',[True,-1,2**63,'0',None,1.0])
def test_invalid_ordinal_is_rejected_before_io(store,ordinal):
    with pytest.raises(files.Unavailable,match='ORDINAL'):store.write_part(JOB,ordinal,b'x')
    assert not list((store.root/JOB).glob('*.part'))


@pytest.mark.parametrize('body',[b'',b'x'*(files.PART_BYTES+1),'text',bytearray(b'x'),None])
def test_part_output_admission_precedes_writes(store,body):
    with pytest.raises(files.Unavailable,match='SIZE'):store.write_part(JOB,0,body)
    assert not path(store).exists()


def test_exact_binary_parts_and_retries_do_not_rewrite_published_bytes(store):
    for ordinal,body in enumerate([b'header\r\n','😀漢字\n"'.encode()*100,b'x'*files.PART_BYTES]):
        part=store.write_part(JOB,ordinal,body)
        assert part==files.Part(ordinal,len(body),hashlib.sha256(body).hexdigest())
        before=path(store,ordinal).stat()
        assert store.read_part(JOB,part)==body
        assert store.write_part(JOB,ordinal,body)==part
        after=path(store,ordinal).stat()
        assert (before.st_ino,before.st_mtime_ns)==(after.st_ino,after.st_mtime_ns)
        assert stat.S_IMODE(after.st_mode)==0o400
    assert not list((store.root/JOB).glob('*.pending'))


def test_file_is_synced_before_no_replace_publish_and_directory_after_unlink(store,monkeypatch):
    trace=[];sync=os.fsync;link=os.link;unlink=os.unlink
    def flush(fd):
        trace.append('file_sync' if stat.S_ISREG(os.fstat(fd).st_mode) else 'directory_sync')
        return sync(fd)
    def publish(*args,**kwargs):
        trace.append('publish')
        return link(*args,**kwargs)
    def remove(*args,**kwargs):
        trace.append('unlink')
        return unlink(*args,**kwargs)
    monkeypatch.setattr(os,'fsync',flush);monkeypatch.setattr(os,'link',publish);monkeypatch.setattr(os,'unlink',remove)
    store.write_part(JOB,0,b'x')
    assert trace==['file_sync','publish','unlink','directory_sync']


@pytest.mark.parametrize('point',['write','file_sync','directory_sync'])
def test_io_failure_never_reports_success_and_exact_retry_recovers(store,monkeypatch,point):
    with monkeypatch.context() as patch:
        original=os.write if point=='write' else os.fsync
        def fail(fd,*args):
            is_file=stat.S_ISREG(os.fstat(fd).st_mode)
            if point=='write' or is_file==(point=='file_sync'):
                raise OSError(28,'sensitive path/content must not escape')
            return original(fd,*args)
        patch.setattr(os,'write' if point=='write' else 'fsync',fail)
        with pytest.raises(files.Unavailable) as error:store.write_part(JOB,0,b'complete')
        assert str(error.value)=='EXPORT_STORE_IO'
    part=store.write_part(JOB,0,b'complete')
    assert store.read_part(JOB,part)==b'complete'
    assert not path(store,suffix='.pending').exists()


def test_zero_length_write_is_not_an_infinite_loop_or_a_published_part(store,monkeypatch):
    with monkeypatch.context() as patch:
        patch.setattr(os,'write',lambda *_:0)
        with pytest.raises(files.Unavailable,match='WRITE_INCOMPLETE'):store.write_part(JOB,0,b'complete')
    assert not path(store).exists() and not path(store,suffix='.pending').exists()


def test_conflicting_part_is_not_overwritten_and_error_contains_no_data_or_path(store):
    original=b'private original'
    part=store.write_part(JOB,0,original)
    with pytest.raises(files.Unavailable) as error:store.write_part(JOB,0,b'private conflicting')
    assert str(error.value)=='EXPORT_PART_CONFLICT'
    assert store.read_part(JOB,part)==original


@pytest.mark.parametrize('size,digest,ordinal',[(True,'a'*64,0),(0,'a'*64,0),(files.PART_BYTES+1,'a'*64,0),
    (1,'not-a-hash',0),(1,'A'*64,0),(1,'a'*64,True)])
def test_bad_committed_descriptor_cannot_be_read_or_deleted(store,size,digest,ordinal):
    original=store.write_part(JOB,0,b'x')
    descriptor=files.Part(ordinal,size,digest)
    with pytest.raises(files.Unavailable):store.read_part(JOB,descriptor)
    with pytest.raises(files.Unavailable):store.delete_part(JOB,descriptor)
    assert store.read_part(JOB,original)==b'x'


def test_corrupt_or_unknown_part_is_not_deleted_as_retention(store):
    part=store.write_part(JOB,0,b'original')
    path(store).chmod(0o600);path(store).write_bytes(b'changed!');path(store).chmod(0o400)
    with pytest.raises(files.Unavailable,match='INTEGRITY'):store.read_part(JOB,part)
    with pytest.raises(files.Unavailable,match='INTEGRITY'):store.delete_part(JOB,part)
    assert path(store).read_bytes()==b'changed!'


def test_published_bytes_must_remain_readonly_even_if_hash_still_matches(store):
    part=store.write_part(JOB,0,b'original')
    path(store).chmod(0o600)
    for operation in (lambda:store.read_part(JOB,part),lambda:store.delete_part(JOB,part),
                      lambda:store.write_part(JOB,0,b'original')):
        with pytest.raises(files.Unavailable,match='NOT_IMMUTABLE'):operation()
    assert path(store).read_bytes()==b'original'


def test_private_but_writable_marker_is_not_treated_as_a_valid_store(store):
    marker=store.root/files.ROOT_MARKER;marker.chmod(0o600)
    with pytest.raises(files.Unavailable,match='NOT_IMMUTABLE'):store.initialize()
    assert marker.read_bytes()==files.MARKER and stat.S_IMODE(marker.stat().st_mode)==0o600


@pytest.mark.parametrize('entry',['symlink','fifo','directory','oversized'])
def test_unsafe_or_oversized_published_entry_never_blocks_or_reads_foreign_data(store,tmp_path,entry):
    outside=tmp_path/'outside';outside.write_bytes(b'valuable')
    target=path(store)
    if entry=='symlink':target.symlink_to(outside)
    elif entry=='fifo':os.mkfifo(target,0o600)
    elif entry=='directory':target.mkdir(mode=0o700)
    else:
        target.write_bytes(b'x'*(files.PART_BYTES+1));target.chmod(0o400)
    descriptor=files.Part(0,8,hashlib.sha256(b'valuable').hexdigest())
    before=time.monotonic()
    for operation in (lambda:store.read_part(JOB,descriptor),lambda:store.delete_part(JOB,descriptor),
                      lambda:store.write_part(JOB,0,b'valuable')):
        with pytest.raises(files.Unavailable):operation()
    assert time.monotonic()-before<2
    assert outside.read_bytes()==b'valuable'
    assert target.exists() or target.is_symlink()


def test_read_requests_are_bounded_including_markers_and_exact_part(store,monkeypatch):
    part=store.write_part(JOB,0,b'x'*files.PART_BYTES)
    read=os.read;requests=[]
    def observe(fd,size):
        requests.append(size)
        return read(fd,size)
    monkeypatch.setattr(os,'read',observe)
    assert store.read_part(JOB,part)==b'x'*files.PART_BYTES
    assert requests and max(requests)<=files.PART_BYTES+1


def test_exact_partial_temporary_is_reclaimed_but_symlink_is_preserved(store,tmp_path):
    pending=path(store,suffix='.pending');pending.write_bytes(b'partial');pending.chmod(0o600)
    part=store.write_part(JOB,0,b'complete')
    assert not pending.exists() and store.read_part(JOB,part)==b'complete'
    outside=tmp_path/'valuable';outside.write_bytes(b'unchanged')
    pending=path(store,1,'.pending');pending.symlink_to(outside)
    with pytest.raises(files.Unavailable):store.write_part(JOB,1,b'new')
    assert pending.is_symlink() and outside.read_bytes()==b'unchanged'


def test_job_writer_lock_fails_fast_and_releases_without_blocking_readers(store):
    original=store.write_part(JOB,0,b'x')
    with store._job(JOB) as fd,store._writer(fd):
        before=time.monotonic()
        with pytest.raises(files.Busy):store.write_part(JOB,1,b'y')
        assert time.monotonic()-before<1
        assert store.read_part(JOB,original)==b'x'
    assert store.read_part(JOB,store.write_part(JOB,1,b'y'))==b'y'


def _crash(root,phase):
    if phase=='after_publish':
        link=os.link
        def stop(*args,**kwargs):
            link(*args,**kwargs)
            os._exit(73)
        os.link=stop
    else:
        write=os.write
        def stop(fd,body):
            write(fd,body[:3])
            os._exit(73)
        os.write=stop
    files.Store(root).write_part(JOB,0,b'complete after process crash')


@pytest.mark.parametrize('phase',['partial_write','after_publish'])
def test_real_process_death_releases_lock_and_resumes_exact_part(store,phase):
    child=multiprocessing.get_context('fork').Process(target=_crash,args=(str(store.root),phase))
    child.start();child.join(5)
    if child.is_alive():
        child.terminate();child.join(2)
        pytest.fail('Private artifact crash test did not terminate')
    assert child.exitcode==73
    assert path(store,suffix='.pending').exists()
    assert path(store).exists()==(phase=='after_publish')
    part=files.Store(store.root).write_part(JOB,0,b'complete after process crash')
    assert files.Store(store.root).read_part(JOB,part)==b'complete after process crash'
    assert not path(store,suffix='.pending').exists()


def test_retention_deletes_only_exact_verified_generated_part(store):
    first=store.write_part(JOB,0,b'first');second=store.write_part(JOB,1,b'second')
    assert store.delete_part(JOB,first) is True
    assert store.delete_part(JOB,first) is False
    assert store.read_part(JOB,second)==b'second'
    assert (store.root/JOB/files.JOB_MARKER).exists()
    assert (store.root/files.ROOT_MARKER).exists()


@pytest.mark.parametrize('job_setup',[False,True])
def test_interrupted_marker_creation_recovers_only_its_own_temporary(tmp_path,job_setup):
    store=files.Store(tmp_path/'generated')
    if job_setup:
        store.initialize();directory=store.root/JOB;directory.mkdir(mode=0o700);name=files.JOB_MARKER
    else:
        directory=store.root;directory.mkdir(mode=0o700);name=files.ROOT_MARKER
    pending=directory/(name+'.pending');pending.write_bytes(b'partial');pending.chmod(0o600)
    if job_setup:store.create_job(JOB)
    else:store.initialize()
    assert not pending.exists()
    assert (directory/name).is_file()


def _marker_crash(root,job_setup):
    link=os.link
    def stop(*args,**kwargs):
        link(*args,**kwargs)
        os._exit(73)
    os.link=stop
    store=files.Store(root)
    if job_setup:store.create_job(JOB)
    else:store.initialize()


@pytest.mark.parametrize('job_setup',[False,True])
def test_real_marker_publication_crash_is_recovered_without_unknown_entry_cleanup(tmp_path,job_setup):
    store=files.Store(tmp_path/'generated')
    if job_setup:store.initialize()
    child=multiprocessing.get_context('fork').Process(target=_marker_crash,args=(str(store.root),job_setup))
    child.start();child.join(5)
    if child.is_alive():
        child.terminate();child.join(2)
        pytest.fail('Private marker crash test did not terminate')
    assert child.exitcode==73
    directory=store.root/JOB if job_setup else store.root
    name=files.JOB_MARKER if job_setup else files.ROOT_MARKER
    assert (directory/(name+'.pending')).exists()
    if job_setup:store.create_job(JOB)
    else:store.initialize()
    assert not (directory/(name+'.pending')).exists()
    assert list(directory.iterdir())==[directory/name]


def test_recognized_root_does_not_remove_a_symlink_temporary_as_repair(store,tmp_path):
    valuable=tmp_path/'valuable';valuable.write_bytes(b'unchanged')
    pending=store.root/(files.ROOT_MARKER+'.pending');pending.symlink_to(valuable)
    with pytest.raises(files.Unavailable):store.initialize()
    assert pending.is_symlink() and valuable.read_bytes()==b'unchanged'
