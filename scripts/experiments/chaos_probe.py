import argparse
import csv
import json
import threading
import time
from datetime import datetime
from pathlib import Path

from experiment_utils import (
    create_run_directory,
    http_request,
    make_url,
    percentile,
    result_items,
    utc_now,
    write_csv,
    write_json,
)


def expected_document_visible(body: bytes, id_field: str, document_id: str) -> bool:
    payload = json.loads(body)
    return any(str(item.get(id_field)) == document_id for item in result_items(payload))


def compute_outage_windows(rows: list[dict]) -> list[dict]:
    outage_windows = []
    last_success = None
    outage_start = None
    for row in rows:
        if row["http_success"]:
            if outage_start is not None:
                first_recovery = datetime.fromisoformat(row["observed_at"])
                last_available = (
                    datetime.fromisoformat(last_success) if last_success is not None else None
                )
                outage_windows.append({
                    "last_success_at": last_success,
                    "first_failure_at": outage_start,
                    "first_recovery_at": row["observed_at"],
                    "bounded_outage_seconds": (
                        round((first_recovery - last_available).total_seconds(), 3)
                        if last_available is not None else None
                    ),
                    "recovered": True,
                })
                outage_start = None
            last_success = row["observed_at"]
        elif outage_start is None:
            outage_start = row["observed_at"]
    if outage_start is not None:
        outage_windows.append({
            "last_success_at": last_success,
            "first_failure_at": outage_start,
            "first_recovery_at": None,
            "bounded_outage_seconds": None,
            "recovered": False,
        })
    return outage_windows


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Probe a public search route during an operator-induced node failure."
    )
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--design", required=True)
    parser.add_argument("--search-url", required=True, help="Gateway/public search URL")
    parser.add_argument("--query", required=True)
    parser.add_argument("--output-dir", type=Path, default=Path("experiment-results"))
    parser.add_argument("--interval-seconds", type=float, default=0.5)
    parser.add_argument("--timeout-seconds", type=float, default=2)
    parser.add_argument("--expected-document-id")
    parser.add_argument("--id-field")
    args = parser.parse_args()
    if args.interval_seconds <= 0 or args.timeout_seconds <= 0:
        parser.error("interval and timeout must be positive")
    if bool(args.expected_document_id) != bool(args.id_field):
        parser.error("--expected-document-id and --id-field must be provided together")

    output = create_run_directory(args.output_dir, args.run_id)
    stop = threading.Event()
    rows = []
    rows_lock = threading.Lock()
    markers = []

    def probe() -> None:
        url = make_url(args.search_url, "", {"q": args.query})
        while not stop.is_set():
            response = http_request(url, timeout=args.timeout_seconds)
            row = {
                "run_id": args.run_id,
                "design": args.design,
                "request_id": response["request_id"],
                "observed_at": response["started_at"],
                "status": response["status"],
                "http_success": response["success"],
                "success": response["success"],
                "expected_result_found": "",
                "stale_response": False,
                "latency_ms": response["latency_ms"],
                "backend_node": response["headers"].get("X-Backend-Node", ""),
                "error": response["error"],
            }
            if response["success"] and args.expected_document_id:
                try:
                    found = expected_document_visible(
                        response["body"], args.id_field, args.expected_document_id
                    )
                    row["expected_result_found"] = found
                    row["stale_response"] = not found
                    row["success"] = found
                except (ValueError, json.JSONDecodeError, UnicodeDecodeError) as exc:
                    row["expected_result_found"] = False
                    row["stale_response"] = True
                    row["success"] = False
                    row["error"] = f"invalid search response: {exc}"
            with rows_lock:
                rows.append(row)
            stop.wait(args.interval_seconds)

    monitor = threading.Thread(target=probe, name="search-probe", daemon=True)
    monitor.start()
    print("Probe activo. Introduce una marca por línea (fault-start, fault-end, recovery, o q para terminar).")
    try:
        while True:
            marker = input("> ").strip()
            if marker.lower() in {"q", "quit", "stop"}:
                break
            if not marker:
                continue
            markers.append({"run_id": args.run_id, "marker": marker, "marked_at": utc_now()})
            print(f"Marca guardada: {marker}")
    except (EOFError, KeyboardInterrupt):
        pass
    finally:
        stop.set()
        monitor.join()

    write_csv(
        output / "probes.csv",
        rows,
        ["run_id", "design", "request_id", "observed_at", "status", "http_success",
         "success", "expected_result_found", "stale_response", "latency_ms",
         "backend_node", "error"],
    )
    with (output / "events.csv").open("w", newline="", encoding="utf-8") as event_file:
        writer = csv.DictWriter(event_file, fieldnames=["run_id", "marker", "marked_at"])
        writer.writeheader()
        writer.writerows(markers)

    failures = sum(1 for row in rows if not row["http_success"])
    success_times = [row["observed_at"] for row in rows if row["http_success"]]
    latencies = [float(row["latency_ms"]) for row in rows]
    outage_windows = compute_outage_windows(rows)
    summary = {
        "run_id": args.run_id,
        "design": args.design,
        "search_url": args.search_url,
        "query": args.query,
        "probe_interval_seconds": args.interval_seconds,
        "timeout_seconds": args.timeout_seconds,
        "probe_count": len(rows),
        "http_successful_probes": len(rows) - failures,
        "failed_probes": failures,
        "timeouts": sum(1 for row in rows if row["error"] == "timeout"),
        "stale_responses": sum(1 for row in rows if row["stale_response"]),
        "latency_mean_ms": round(sum(latencies) / len(latencies), 3) if latencies else None,
        "latency_p95_ms": percentile(latencies, 0.95),
        "latency_max_ms": max(latencies) if latencies else None,
        "availability_observed": round((len(rows) - failures) / len(rows), 6) if rows else None,
        "first_success_at": success_times[0] if success_times else None,
        "last_success_at": success_times[-1] if success_times else None,
        "outage_windows": outage_windows,
        "markers": markers,
        "completed_at": utc_now(),
        "interpretation": (
            "Outage boundaries are bounded by probe timestamps; use events.csv and deployment "
            "logs to correlate operator fault markers, readiness, routing and takeover."
        ),
    }
    write_json(output / "summary.json", summary)
    print(json.dumps(summary, indent=2, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
