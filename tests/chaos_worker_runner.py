"""Subprocess worker runner used by tests/test_postgres_chaos.py."""

import argparse
import os
import pathlib
import time

from tracepulse.queue.postgres_queue import PostgresQueue
from tracepulse.worker import default_process_logs, process_once


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--worker-id", required=True)
    parser.add_argument("--mode", choices=["hang", "drain"], required=True)
    parser.add_argument("--lease-seconds", type=float, default=1.5)
    parser.add_argument("--ready-file", type=str, default="")
    args = parser.parse_args()

    db_url = os.environ["DATABASE_URL"]
    queue = PostgresQueue(db_url)
    try:
        if args.mode == "hang":
            def _hang_handler(_job):
                if args.ready_file:
                    pathlib.Path(args.ready_file).write_text("claimed", encoding="utf-8")
                # Sleep indefinitely without heartbeat so SIGKILL leaves an unrenewed lease.
                time.sleep(60.0)
                return {"line_count": 0}

            while True:
                claimed = queue.claim_batch(
                    args.worker_id,
                    limit=1,
                    lease_seconds=args.lease_seconds,
                )
                if claimed:
                    _hang_handler(claimed[0])
                    return
                time.sleep(0.05)
        else:
            process_once(
                queue,
                args.worker_id,
                handler=default_process_logs,
                lease_seconds=args.lease_seconds,
                heartbeat_interval=0.0,
                limit=10,
            )
    finally:
        queue.close()


if __name__ == "__main__":
    main()
