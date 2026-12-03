"""Pure host-signal decoder; rendering/orchestration integration follows."""

import json
import subprocess
import shutil

import pytest


def evaluate(expression):
    if not shutil.which("node"):
        pytest.skip("Node is required for the host-signal decoder")
    script = "global.window=global;require('./app/static/console-host-signals.js');const signal=RaijinHostSignals;console.log(JSON.stringify("+expression+"));"
    result = subprocess.run(["node", "-e", script], capture_output=True, text=True, check=True)
    return json.loads(result.stdout)


def test_missing_service_is_unknown_not_zero_even_when_domain_has_counts():
    assert evaluate("signal.cohort({},'transfer_worker',{active:5,busy:2})") == {"active": None, "busy": None, "idle": None}
    assert evaluate("signal.cohort({available:false,services:{transfer_worker:'active'}},'transfer_worker',{active:5,busy:2})") == {"active": None, "busy": None, "idle": None}


def test_observed_stop_is_known_zero_and_running_service_uses_bounded_occupancy():
    assert evaluate("signal.cohort({available:true,services:{transfer_worker:'inactive'}},'transfer_worker',{active:5,busy:2})") == {"active": 0, "busy": 0, "idle": 0}
    assert evaluate("signal.cohort({services:{transfer_worker:'running'}},'transfer_worker',{active:5,busy:9})") == {"active": 5, "busy": 5, "idle": 0}
    assert evaluate("signal.cohort({services:{transfer_worker:'active'}},'transfer_worker',{active:5,busy:2})") == {"active": 5, "busy": 2, "idle": 3}


@pytest.mark.parametrize("state", ["activating", "deactivating", "unknown", "unavailable"])
def test_transitions_and_unavailable_values_do_not_report_an_observed_stop(state):
    assert evaluate("signal.cohort({services:{worker:"+json.dumps(state)+"}},'worker',{active:1,busy:0})") == {"active": None, "busy": None, "idle": None}


def test_missing_or_invalid_resource_value_is_distinct_from_a_measured_zero():
    assert evaluate("[null,undefined,'',false,-1,NaN,Infinity,0,'0',22.5].map(signal.measure)") == [None]*7+[0, 0, 22.5]
    assert evaluate("signal.cohort({services:{worker:'active'}},'worker',{})") == {"active": None, "busy": None, "idle": None}
    assert evaluate("signal.cohort({services:{worker:'active'}},'worker',{active:1,busy:null})") == {"active": 1, "busy": None, "idle": None}


def test_missing_backup_needs_two_distinct_samples_not_two_renders_and_resets_after_backup():
    assert evaluate("""(() => {
      const observe=signal.backupTracker(), sample=(time,backup)=>({available:true,generated_at:time,last_postgres_backup:backup});
      return [observe(null),observe({available:false}),observe(sample('a',null)),
        observe(sample('a',null)),observe(sample('b',null)),observe(sample('b',null)),
        observe(sample('c',{})),observe(sample('d',null)),observe(sample('e',null))];
    })()""") == [False, False, False, False, True, True, False, False, True]
