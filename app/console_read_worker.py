"""One bounded consolidator lane hosted by the existing controller process."""

from threading import Event, Thread

from app import console_read_models


def start(engine):
    stop = Event()

    def loop():
        delay = 1.0
        while not stop.is_set():
            try:
                result = console_read_models.consume_if_enabled(engine)
                delay = .25 if result.get("processed") else 5.0
            except Exception as error:
                # SQL/URL/credentials must not appear in controller logs.
                print(f"console consolidator transaction failed: {type(error).__name__}", flush=True)
                delay = min(60.0, max(5.0, delay * 2))
            stop.wait(delay)

    thread = Thread(target=loop, name="console-consolidator", daemon=False)
    thread.start()

    def close():
        stop.set()
        # Never acknowledge controller shutdown while a writer still exists.
        # Production SQL/lock timeouts bound statements; the unit is atomic.
        thread.join()

    return close
