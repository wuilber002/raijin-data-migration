"""The consolidator must stop at a transaction boundary and redact failures."""

from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from threading import Event

import pytest

from app import console_read_worker as worker


@pytest.fixture(autouse=True)
def no_runtime_probe_or_activation(monkeypatch):
    monkeypatch.setattr(worker.automation.Admission, 'allowed', lambda self: True)
    monkeypatch.setattr(worker.automation, 'prepare', lambda _engine: False)
    monkeypatch.setattr(worker.scheduled, 'advance', lambda _engine: False)
    monkeypatch.setattr(worker.scheduled, 'publish', lambda _engine: False)
    monkeypatch.setattr(worker.reports, 'advance', lambda _engine: False)
    monkeypatch.setattr(worker.reports, 'publish', lambda _engine: False)


def test_close_waits_for_in_flight_transaction(monkeypatch):
    entered, release, closing, closed = Event(), Event(), Event(), Event()

    def consume(_engine, **budget):
        assert budget == {"batch_size": 37, "budget_seconds": .5}
        entered.set()
        assert release.wait(5)
        return {"processed": 1}

    monkeypatch.setattr(worker.console_read_models, "consume_if_enabled", consume)
    close = worker.start(object(), budget=worker.Budget(batch_size=37, budget_seconds=.5))
    assert entered.wait(2)

    def stop():
        closing.set()
        close()
        closed.set()

    with ThreadPoolExecutor(max_workers=1) as pool:
        future = pool.submit(stop)
        assert closing.wait(2)
        assert not closed.wait(.05)
        release.set()
        future.result(timeout=3)
    assert closed.is_set()


def test_failure_logging_does_not_leak_sql_or_provider_secrets(monkeypatch, capsys):
    attempted = Event()

    def consume(_engine, **_budget):
        attempted.set()
        raise ValueError("SELECT secret FROM credentials; https://oci.test/p/SECRET/token")

    monkeypatch.setattr(worker.console_read_models, "consume_if_enabled", consume)
    close = worker.start(object())
    assert attempted.wait(2)
    close()
    output = capsys.readouterr().out
    assert "ValueError" in output
    assert "SECRET" not in output and "SELECT" not in output and "credentials" not in output


def test_default_budget_matches_existing_runtime_and_explicit_environment_is_bounded():
    assert worker.Budget.from_environment({}) == worker.Budget(200, 2.0, 5.0)
    assert worker.Budget.from_environment({
        "RAIJIN_CONSOLE_READ_BATCH_SIZE": "50", "RAIJIN_CONSOLE_READ_BUDGET_SECONDS": ".25",
        "RAIJIN_CONSOLE_READ_IDLE_SECONDS": "10",
    }) == worker.Budget(50, .25, 10)


@pytest.mark.parametrize("name,value", [
    ("BATCH_SIZE", "0"), ("BATCH_SIZE", "1001"), ("BATCH_SIZE", "2.5"),
    ("BUDGET_SECONDS", "nan"), ("BUDGET_SECONDS", "inf"), ("BUDGET_SECONDS", "0"),
    ("BUDGET_SECONDS", "30.1"), ("IDLE_SECONDS", "0"), ("IDLE_SECONDS", "61"),
    ("BATCH_SIZE", "https://oci.test/p/PRIVATE_TOKEN"),
])
def test_invalid_budget_is_rejected_without_echoing_the_input(name, value):
    with pytest.raises(ValueError) as failure:
        worker.Budget.from_environment({"RAIJIN_CONSOLE_READ_" + name: value})
    assert str(failure.value) == "Invalid console read-model resource budget"


def test_invalid_budget_does_not_start_a_thread(monkeypatch):
    monkeypatch.setenv("RAIJIN_CONSOLE_READ_BATCH_SIZE", "1001")
    monkeypatch.setattr(worker, "Thread", lambda *_a, **_k: pytest.fail("Invalid configuration started a thread"))
    with pytest.raises(ValueError, match="resource budget"):
        worker.start(object())


def test_deployment_forwards_budget_only_to_the_controller():
    launcher = Path("scripts/start-runtime.sh").read_text()
    compose = Path("docker-compose.yml").read_text()
    controller = launcher[launcher.index('if [[ "$worker_role" == raikou-shin ]]; then'):
                          launcher.index('elif [[ "$worker_role" == raikou-sei ]]; then')]
    for suffix, default in (("BATCH_SIZE", "200"), ("BUDGET_SECONDS", "2"), ("IDLE_SECONDS", "5")):
        assert f'-e "RAIJIN_CONSOLE_READ_{suffix}=${{RAIJIN_CONSOLE_READ_{suffix}-{default}}}"' in controller
        assert f'RAIJIN_CONSOLE_READ_{suffix}: ${{RAIJIN_CONSOLE_READ_{suffix}-{default}}}' in compose


@pytest.mark.parametrize('result,expected',[
    ({'processed':0,'inventory_processed':50,'scan_only':True},5.),
    ({'processed':1,'inventory_processed':10,'scan_only':False},.25),
    ({'processed':0,'inventory_processed':1,'scan_only':False},.25),
    ({'processed':0,'inventory_processed':0},5.),
])
def test_paid_metadata_only_scans_use_idle_delay(result,expected):
    assert worker._poll_delay(result,worker.Budget())==expected
