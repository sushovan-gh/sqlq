"""Command-line interface for sqlq (invoked via python -m sqlq or sqlq)."""

from __future__ import annotations

import argparse
import json
import sys
from collections.abc import Sequence
from typing import cast

from sqlq.models import JsonValue
from sqlq.queue import JobQueue
from sqlq.tasks import resolve_handler
from sqlq.worker import ProcessWorker, SyncWorker, WorkerConfig


def build_parser() -> argparse.ArgumentParser:
    """Construct the argparse parser for the sqlq CLI."""
    parser = argparse.ArgumentParser(
        prog="sqlq",
        description="Lightweight durable job queue backed by SQLite.",
    )
    parser.add_argument(
        "--db",
        default="sqlq.db",
        help="Path to the SQLite database file (default: sqlq.db).",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    # enqueue
    p_enq = sub.add_parser("enqueue", help="Enqueue a new JSON job.")
    p_enq.add_argument("--queue", default="default", help="Target queue name.")
    p_enq.add_argument("--payload", required=True, help="JSON-encoded job payload.")
    p_enq.add_argument("--task", default=None, help="Optional registered task name.")
    p_enq.add_argument("--delay", type=float, default=0.0, help="Delay in seconds.")
    p_enq.add_argument("--priority", type=int, default=0, help="Job priority (higher runs first).")
    p_enq.add_argument("--max-attempts", type=int, default=3, help="Maximum attempts before dead.")

    # stats
    p_stats = sub.add_parser("stats", help="Show job counts by status.")
    p_stats.add_argument("--queue", default=None, help="Filter stats to one queue.")
    p_stats.add_argument("--json", action="store_true", dest="as_json", help="Emit JSON output.")

    # dead
    p_dead = sub.add_parser("dead", help="Inspect, requeue, or purge dead-lettered jobs.")
    dead_sub = p_dead.add_subparsers(dest="dead_command", required=True)

    p_dead_list = dead_sub.add_parser("list", help="List dead jobs.")
    p_dead_list.add_argument("--queue", default=None, help="Filter by queue.")
    p_dead_list.add_argument("--limit", type=int, default=50, help="Max rows to display.")
    p_dead_list.add_argument("--json", action="store_true", dest="as_json", help="Emit JSON.")

    p_dead_req = dead_sub.add_parser("requeue", help="Requeue dead jobs back to queued.")
    p_dead_req.add_argument("--id", type=int, default=None, dest="job_id", help="Specific job ID.")
    p_dead_req.add_argument(
        "--all", action="store_true", dest="requeue_all", help="Requeue all dead jobs."
    )
    p_dead_req.add_argument("--queue", default=None, help="Optional queue filter.")

    p_dead_purge = dead_sub.add_parser("purge", help="Delete dead jobs.")
    p_dead_purge.add_argument("--queue", default=None, help="Optional queue filter.")
    p_dead_purge.add_argument(
        "--older-than", type=float, default=None, help="Age threshold in seconds."
    )

    # worker
    p_worker = sub.add_parser("worker", help="Run a worker consuming jobs from SQLite.")
    p_worker.add_argument("--queue", default="default", help="Queue to consume.")
    p_worker.add_argument("--handler", required=True, help="Import path module:callable.")
    p_worker.add_argument("--concurrency", type=int, default=1, help="Worker thread/process count.")
    p_worker.add_argument(
        "--mode",
        choices=("thread", "process"),
        default="thread",
        help="Worker execution mode.",
    )
    p_worker.add_argument("--lease", type=float, default=30.0, help="Lease timeout in seconds.")
    p_worker.add_argument("--poll", type=float, default=0.05, help="Poll interval in seconds.")
    p_worker.add_argument("--max-jobs", type=int, default=None, help="Stop after N jobs.")
    p_worker.add_argument(
        "--stop-when-empty",
        action="store_true",
        help="Exit once the queue has no immediately runnable jobs.",
    )

    return parser


def main(argv: Sequence[str] | None = None) -> int:
    """Parse arguments, execute the requested subcommand, and return an exit code."""
    parser = build_parser()
    args = parser.parse_args(argv)

    if args.command == "worker":
        cfg = WorkerConfig(
            queue=args.queue,
            lease_seconds=args.lease,
            poll_interval=args.poll,
            max_jobs=args.max_jobs,
            stop_when_empty=args.stop_when_empty,
        )
        if args.mode == "process":
            proc_worker = ProcessWorker(
                args.db,
                args.handler,
                concurrency=args.concurrency,
                config=cfg,
            )
            processed = proc_worker.run()
        else:
            handler = resolve_handler(args.handler)
            with JobQueue(args.db) as q:
                worker = SyncWorker(q, handler, concurrency=args.concurrency, config=cfg)
                processed = worker.run()
        print(f"processed={processed}")
        return 0

    with JobQueue(args.db) as q:
        if args.command == "enqueue":
            try:
                payload = cast(JsonValue, json.loads(args.payload))
            except ValueError as exc:
                print(f"error: invalid JSON payload: {exc}", file=sys.stderr)
                return 2
            job_id = q.enqueue(
                payload,
                queue=args.queue,
                task=args.task,
                delay=args.delay,
                priority=args.priority,
                max_attempts=args.max_attempts,
            )
            print(job_id)
            return 0

        if args.command == "stats":
            st = q.stats(queue=args.queue)
            if args.as_json:
                print(
                    json.dumps(
                        {
                            "queue": st.queue,
                            "queued": st.queued,
                            "running": st.running,
                            "done": st.done,
                            "failed": st.failed,
                            "dead": st.dead,
                            "total": st.total,
                        }
                    )
                )
            else:
                print(
                    f"queued={st.queued} running={st.running} done={st.done} "
                    f"failed={st.failed} dead={st.dead} total={st.total}"
                )
            return 0

        if args.command == "dead":
            if args.dead_command == "list":
                jobs = q.list_dead(queue=args.queue, limit=args.limit)
                if args.as_json:
                    print(
                        json.dumps(
                            [
                                {
                                    "id": j.id,
                                    "queue": j.queue,
                                    "task": j.task,
                                    "attempts": j.attempts,
                                    "max_attempts": j.max_attempts,
                                    "last_error": j.last_error,
                                    "payload": j.payload,
                                }
                                for j in jobs
                            ]
                        )
                    )
                else:
                    for j in jobs:
                        print(
                            f"id={j.id} queue={j.queue} attempts={j.attempts}/{j.max_attempts} "
                            f"error={j.last_error}"
                        )
                return 0

            if args.dead_command == "requeue":
                if args.job_id is None and not args.requeue_all:
                    print("error: pass --id JOB_ID or --all", file=sys.stderr)
                    return 2
                count = q.requeue_dead(args.job_id, queue=args.queue)
                print(f"requeued={count}")
                return 0

            if args.dead_command == "purge":
                count = q.purge_dead(queue=args.queue, older_than_seconds=args.older_than)
                print(f"purged={count}")
                return 0

    return 1  # pragma: no cover


def cli_entry() -> None:
    """Console script entry point."""
    raise SystemExit(main())
