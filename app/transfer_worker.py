"""Dedicated rollout entrypoint for the Raiju transfer consumer."""

from app.component_worker import main
from app.transfer_execution import run_once
from app.main import SessionLocal
from app.raiju_throughput import publishing


if __name__ == "__main__":
    with publishing(SessionLocal):
        main(run_once)
