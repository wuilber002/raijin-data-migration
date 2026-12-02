"""The consolidator must stop at a transaction boundary and redact failures."""

from concurrent.futures import ThreadPoolExecutor
from threading import Event

from app import console_read_worker as worker


def test_close_waits_for_in_flight_transaction(monkeypatch):
    entered, release, closing, closed = Event(), Event(), Event(), Event()

    def consume(_engine):
        entered.set()
        assert release.wait(5)
        return {"processed": 1}

    monkeypatch.setattr(worker.console_read_models, "consume_if_enabled", consume)
    close = worker.start(object())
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

    def consume(_engine):
        attempted.set()
        raise ValueError("SELECT secret FROM credentials; https://oci.test/p/SECRET/token")

    monkeypatch.setattr(worker.console_read_models, "consume_if_enabled", consume)
    close = worker.start(object())
    assert attempted.wait(2)
    close()
    output = capsys.readouterr().out
    assert "ValueError" in output
    assert "SECRET" not in output and "SELECT" not in output and "credentials" not in output
