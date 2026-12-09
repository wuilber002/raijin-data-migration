"""Start the actual Kei entrypoint in a local subprocess; never cloud/Podman."""
import json
import os
from pathlib import Path
import subprocess
import sys
import time

from sqlalchemy import select

from app import maintenance
from test_maintenance import database


def test_real_entrypoint_acknowledges_maintenance_and_stops_cleanly(database,tmp_path):
    maintenance.enter(database,actor='test',reason='Kei process smoke')
    heartbeat=tmp_path/'raikou-kei.json'
    revision='d'*40
    environment=dict(os.environ,DATABASE_URL=str(database.url),
        RAIJIN_WORKER_ROLE='raikou-kei',RAIJIN_BUILD_REVISION=revision,
        RAIJIN_COMPONENT_HEARTBEAT_FILE=str(heartbeat))
    process=subprocess.Popen([sys.executable,'-m','app.statistics_worker'],
        cwd=Path(__file__).resolve().parents[1],env=environment,
        stdout=subprocess.PIPE,stderr=subprocess.STDOUT,text=True)
    try:
        deadline=time.monotonic()+30
        while time.monotonic()<deadline and process.poll() is None:
            if heartbeat.exists() and json.loads(heartbeat.read_text()).get('state')=='READY':
                break
            time.sleep(.05)
        else:
            raise AssertionError('Kei did not acknowledge the held runtime')
        with database.connect() as connection:
            participant=connection.execute(select(maintenance.participants).where(
                maintenance.participants.c.component=='raikou-kei')).mappings().one()
            assert participant['state']=='HELD' and participant['revision']==revision
            assert participant['process_id']!=maintenance.PROCESS_ID
            assert connection.execute(select(maintenance.operations)).first() is None
        process.terminate()
        output=process.communicate(timeout=15)[0]
        assert process.returncode==0,output
        assert json.loads(heartbeat.read_text())['state']=='STOPPED'
        assert 'Traceback' not in output
    finally:
        if process.poll() is None:
            process.terminate()
            try:
                process.communicate(timeout=15)
            except subprocess.TimeoutExpired:
                process.kill()
                process.communicate(timeout=5)
