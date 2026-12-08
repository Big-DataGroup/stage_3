import argparse
import csv
import json
import statistics
from collections import Counter, defaultdict
from pathlib import Path

from experiment_utils import percentile, write_csv, write_json


def read_events(run_dir: Path) -> list[dict]:
    events = []
    for path in sorted((run_dir / "raw-logs").glob("*.events.jsonl")):
        with path.open(encoding="utf-8") as source:
            for line_number, line in enumerate(source, start=1):
                if not line.strip():
                    continue
                try:
                    event = json.loads(line)
                except json.JSONDecodeError as exc:
                    raise ValueError(f"Invalid JSON in {path}:{line_number}: {exc}") from exc
                if isinstance(event, dict):
                    events.append(event)
    if not events:
        raise ValueError(f"No event logs found under {run_dir / 'raw-logs'}")
    return events


def task_analysis(events: list[dict]) -> tuple[list[dict], list[dict]]:
    claimed = {}
    completed = []
    failed = Counter()
    for event in events:
        task_id = event.get("task_id")
        kind = str(event.get("type", "")).lower()
        if event.get("event") == "task_claimed" and task_id:
            claimed[task_id] = event
        elif event.get("event") == "task_completed" and task_id:
            completed.append(event)
        elif event.get("event") in {"task_failed", "task_lease_expired"}:
            failed[kind or str(task_id or "unknown").split("-", 1)[0]] += 1

    task_rows = []
    by_type = defaultdict(list)
    for event in completed:
        claim = claimed.get(event["task_id"], {})
        task_type = str(event.get("type") or claim.get("type") or "unknown").lower()
        start_ms = claim.get("ts_ms")
        end_ms = event.get("ts_ms")
        duration_ms = (
            round((end_ms - start_ms), 3)
            if isinstance(start_ms, (int, float)) and isinstance(end_ms, (int, float))
            else None
        )
        task_rows.append({
            "task_id": event["task_id"],
            "task_type": task_type,
            "book_id": event.get("book_id", claim.get("book_id", "")),
            "worker_id": event.get("worker_id", claim.get("worker_id", "")),
            "claimed_at": claim.get("ts", ""),
            "completed_at": event.get("ts", ""),
            "duration_ms": duration_ms,
        })
        by_type[task_type].append(event)

    summaries = []
    for task_type, type_events in sorted(by_type.items()):
        type_claims = [
            event for event in events
            if event.get("event") == "task_claimed"
            and str(event.get("type", "")).lower() == task_type
            and isinstance(event.get("ts_ms"), (int, float))
        ]
        completed_times = [
            event["ts_ms"] for event in type_events
            if isinstance(event.get("ts_ms"), (int, float))
        ]
        duration_values = [
            row["duration_ms"] for row in task_rows
            if row["task_type"] == task_type and row["duration_ms"] is not None
        ]
        elapsed_seconds = (
            (max(completed_times) - min(event["ts_ms"] for event in type_claims)) / 1000
            if type_claims and completed_times else None
        )
        summaries.append({
            "task_type": task_type,
            "completed_tasks": len(type_events),
            "failed_or_expired_events": failed[task_type],
            "measurement_window_seconds": round(elapsed_seconds, 3) if elapsed_seconds else None,
            "completed_tasks_per_second": (
                round(len(type_events) / elapsed_seconds, 3) if elapsed_seconds else None
            ),
            "task_duration_mean_ms": (
                round(statistics.mean(duration_values), 3) if duration_values else None
            ),
            "task_duration_p95_ms": percentile(duration_values, 0.95),
            "task_duration_max_ms": max(duration_values) if duration_values else None,
        })
    return task_rows, summaries


def search_analysis(events: list[dict]) -> dict:
    searches = [event for event in events if event.get("event") == "search_request"]
    durations = [
        float(event["duration_us"]) / 1000
        for event in searches
        if isinstance(event.get("duration_us"), (int, float))
    ]
    return {
        "request_count": len(searches),
        "status_counts": dict(sorted(Counter(str(event.get("status", "unknown")) for event in searches).items())),
        "application_duration_mean_ms": round(statistics.mean(durations), 3) if durations else None,
        "application_duration_p95_ms": percentile(durations, 0.95),
        "application_duration_max_ms": max(durations) if durations else None,
        "latency_layer": "worker application event; excludes client, network and gateway time",
    }


def replica_analysis(events: list[dict]) -> dict:
    values = [
        float(event["since_publish_ms"])
        for event in events
        if event.get("event") == "index_loaded"
        and isinstance(event.get("since_publish_ms"), (int, float))
    ]
    return {
        "sample_count": len(values),
        "mean_ms": round(statistics.mean(values), 3) if values else None,
        "p95_ms": percentile(values, 0.95),
        "max_ms": max(values) if values else None,
        "source": "index_loaded.since_publish_ms",
    }


def takeover_analysis(run_dir: Path) -> dict:
    candidates = [
        run_dir / "reconciliation" / "reconciliation-fallo-takeovers.csv",
        run_dir / "reconciliation-fallo-takeovers.csv",
    ]
    for path in candidates:
        if path.is_file():
            with path.open(newline="", encoding="utf-8") as source:
                delays = [int(row["delay_ms"]) for row in csv.DictReader(source)]
            return {
                "sample_count": len(delays),
                "delay_ms": delays,
                "mean_ms": round(statistics.mean(delays), 3) if delays else None,
                "p95_ms": percentile(delays, 0.95),
                "max_ms": max(delays) if delays else None,
            }
    return {"sample_count": 0, "delay_ms": [], "mean_ms": None, "p95_ms": None, "max_ms": None}


def analyze(run_dir: Path, output_dir: Path) -> dict:
    events = read_events(run_dir)
    task_rows, task_summaries = task_analysis(events)
    hosts = sorted({str(event["hostname"]) for event in events if event.get("hostname")})
    workers = sorted({
        str(event["worker_id"])
        for event in events
        if event.get("event") == "worker_started" and event.get("worker_id")
    })
    resources_present = any(
        (run_dir / name).is_file()
        for name in ("metrics.csv", "metrics-node.csv")
    ) or any(run_dir.glob("metrics-*.csv"))
    summary = {
        "run_id": run_dir.name,
        "analysis_type": "retrospective archived logs; not a controlled benchmark",
        "source_files": len(list((run_dir / "raw-logs").glob("*.events.jsonl"))),
        "event_count": len(events),
        "physical_hosts_in_application_logs": hosts,
        "worker_ids_started": workers,
        "ingestion_and_indexing": task_summaries,
        "search": search_analysis(events),
        "replica_freshness": replica_analysis(events),
        "takeover": takeover_analysis(run_dir),
        "host_cpu_ram_network_metrics_available": resources_present,
        "limitations": [
            "Archived runs were not paired A/B experiments with controlled corpus, workload and resource budgets.",
            "Search events are sparse and measure worker application duration, not external client latency or availability.",
            "CPU, RAM and network metrics are absent unless a separate metrics-*.csv is present.",
            "A single logged physical host does not establish physical-node scaling or node-failure tolerance.",
        ],
    }
    destination = output_dir / run_dir.name
    destination.mkdir(parents=True, exist_ok=True)
    write_json(destination / "summary.json", summary)
    write_csv(destination / "tasks.csv", task_rows, [
        "task_id", "task_type", "book_id", "worker_id", "claimed_at", "completed_at", "duration_ms",
    ])
    write_csv(destination / "search.csv", [
        {
            "ts": event.get("ts", ""),
            "request_id": event.get("request_id", ""),
            "worker_id": event.get("worker_id", ""),
            "status": event.get("status", ""),
            "duration_us": event.get("duration_us", ""),
            "index_version": event.get("index_version", ""),
        }
        for event in events if event.get("event") == "search_request"
    ], ["ts", "request_id", "worker_id", "status", "duration_us", "index_version"])
    return summary


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Derive reproducible metrics from archived application logs without claiming a controlled benchmark."
    )
    parser.add_argument("--runs-root", type=Path, default=Path("docs/evidence/runs"))
    parser.add_argument("--output-dir", type=Path, default=Path("docs/evidence/persona3-analysis"))
    parser.add_argument("--run-id", action="append", help="Repeat to select specific archived runs")
    args = parser.parse_args()

    runs = [args.runs_root / run_id for run_id in args.run_id] if args.run_id else sorted(
        path for path in args.runs_root.iterdir()
        if path.is_dir() and (path / "raw-logs").is_dir()
    )
    if not runs:
        parser.error(f"No archived runs found under {args.runs_root}")
    summaries = [analyze(path, args.output_dir) for path in runs]
    write_json(args.output_dir / "summary.json", {
        "analysis_type": "retrospective archived logs; not a controlled benchmark",
        "runs": summaries,
    })
    print(json.dumps({
        "analyzed_runs": [summary["run_id"] for summary in summaries],
        "output_dir": str(args.output_dir),
    }, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
