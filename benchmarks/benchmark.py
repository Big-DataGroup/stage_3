import argparse
import concurrent.futures
import hashlib
import json
import threading
import time
from itertools import cycle
from pathlib import Path

from experiment_utils import (
    create_run_directory,
    host_name,
    http_request,
    make_url,
    percentile,
    result_document_id,
    result_items,
    search_query_params,
    utc_now,
    write_csv,
    write_json,
)


FIELDS = [
    "run_id", "design", "operation", "worker_id", "request_id", "started_at",
    "url", "status", "http_success", "success", "latency_ms", "response_bytes", "response_sha256",
    "backend_node", "index_version", "result_count", "correct", "error",
]


def parse_requests(path: Path) -> list[dict]:
    requests = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(requests, list) or not requests:
        raise ValueError("The request file must contain a non-empty JSON array")
    for item in requests:
        if not isinstance(item, dict) or not isinstance(item.get("q"), str) or not item["q"].strip():
            raise ValueError("Each search entry must be an object with a non-empty 'q' string")
        search_query_params(item)
        if "expected_ids" in item and not isinstance(item["expected_ids"], list):
            raise ValueError("'expected_ids' must be a JSON array when provided")
    return requests


def make_record(
    run_id: str,
    design: str,
    operation: str,
    worker_id: str,
    url: str,
    response: dict,
    query: dict | None = None,
    id_field: str = "auto",
) -> dict:
    backend = response["headers"].get("X-Backend-Node", "")
    index_version = response["headers"].get("X-Index-Version", "")
    result_count = None
    correct = None
    success = response["success"]
    error = response["error"]
    if not backend and response["body"]:
        try:
            payload = json.loads(response["body"])
            backend = payload.get("served_by", "") if isinstance(payload, dict) else ""
        except (json.JSONDecodeError, UnicodeDecodeError):
            payload = None
    else:
        payload = None
    if success and query is not None:
        try:
            if payload is None:
                payload = json.loads(response["body"])
            items = result_items(payload)
            result_count = len(items)
            if query is not None and "expected_ids" in query:
                actual_ids = sorted(result_document_id(item, id_field) for item in items)
                expected_ids = sorted(str(value) for value in query["expected_ids"])
                correct = actual_ids == expected_ids and len(actual_ids) == len(items)
                success = correct
                if not correct:
                    error = "result IDs do not match expected_ids"
        except (ValueError, KeyError, json.JSONDecodeError, UnicodeDecodeError) as exc:
            success = False
            error = f"invalid search response: {exc}"
    return {
        "run_id": run_id,
        "design": design,
        "operation": operation,
        "worker_id": worker_id,
        "request_id": response["request_id"],
        "started_at": response["started_at"],
        "url": url,
        "status": response["status"],
        "http_success": response["success"],
        "success": success,
        "latency_ms": response["latency_ms"],
        "response_bytes": len(response["body"]),
        "response_sha256": hashlib.sha256(response["body"]).hexdigest(),
        "backend_node": backend,
        "index_version": index_version,
        "result_count": result_count,
        "correct": correct,
        "error": error,
    }


def summarize(rows: list[dict], duration_seconds: float) -> dict:
    latencies = [float(row["latency_ms"]) for row in rows]
    successes = sum(1 for row in rows if row["success"])
    return {
        "requests": len(rows),
        "successful_requests": successes,
        "failed_requests": len(rows) - successes,
        "http_successful_requests": sum(1 for row in rows if row["http_success"]),
        "incorrect_search_results": sum(1 for row in rows if row["correct"] is False),
        "timeouts": sum(1 for row in rows if row["error"] == "timeout"),
        "throughput_successful_requests_per_second": round(successes / duration_seconds, 3),
        "latency_mean_ms": round(sum(latencies) / len(latencies), 3) if latencies else None,
        "latency_p95_ms": percentile(latencies, 0.95),
        "latency_max_ms": max(latencies) if latencies else None,
    }


def main() -> int:
    parser = argparse.ArgumentParser(description="Run a fixed-configuration search load test.")
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--design", required=True)
    parser.add_argument("--base-url", required=True)
    parser.add_argument("--path", default="/api/search")
    parser.add_argument("--queries", type=Path, required=True, help="JSON array of query objects")
    parser.add_argument(
        "--id-field",
        default="auto",
        help="Result ID field; auto prefers non-null document_id, then bookId",
    )
    parser.add_argument("--output-dir", type=Path, default=Path("experiment-results"))
    parser.add_argument("--concurrency", type=int, default=4)
    parser.add_argument("--warmup-seconds", type=float, default=10)
    parser.add_argument("--duration-seconds", type=float, default=60)
    parser.add_argument("--timeout-seconds", type=float, default=5)
    parser.add_argument("--worker-id", default="")
    args = parser.parse_args()

    if args.concurrency < 1 or args.duration_seconds <= 0 or args.warmup_seconds < 0:
        parser.error("concurrency and duration must be positive; warm-up cannot be negative")
    queries = parse_requests(args.queries)
    output = create_run_directory(args.output_dir, args.run_id)
    worker_id = args.worker_id or host_name()
    query_cycle = cycle(queries)
    query_lock = threading.Lock()

    def request_once() -> dict:
        with query_lock:
            query = next(query_cycle)
        params = search_query_params(query)
        url = make_url(args.base_url, args.path, params)
        response = http_request(url, timeout=args.timeout_seconds)
        return make_record(
            args.run_id, args.design, "search", worker_id, url, response, query, args.id_field
        )

    def phase(deadline: float, record: bool) -> list[dict]:
        rows: list[dict] = []

        def worker() -> list[dict]:
            completed = []
            while time.monotonic() < deadline:
                row = request_once()
                if record:
                    completed.append(row)
            return completed

        with concurrent.futures.ThreadPoolExecutor(max_workers=args.concurrency) as executor:
            futures = [executor.submit(worker) for _ in range(args.concurrency)]
            for future in concurrent.futures.as_completed(futures):
                rows.extend(future.result())
        return rows

    start_time = utc_now()
    warmup_deadline = time.monotonic() + args.warmup_seconds
    if args.warmup_seconds:
        phase(warmup_deadline, False)
    measurement_start = time.monotonic()
    measurement_start_utc = utc_now()
    rows = phase(measurement_start + args.duration_seconds, True)
    measurement_elapsed = time.monotonic() - measurement_start
    measurement_window = args.duration_seconds

    write_csv(output / "requests.csv", rows, FIELDS)
    summary = {
        "run_id": args.run_id,
        "design": args.design,
        "operation": "search",
        "base_url": args.base_url,
        "path": args.path,
        "host": host_name(),
        "worker_id": worker_id,
        "started_at": start_time,
        "measurement_started_at": measurement_start_utc,
        "completed_at": utc_now(),
        "queries_file": str(args.queries),
        "query_count": len(queries),
        "id_field": args.id_field,
        "concurrency": args.concurrency,
        "warmup_seconds": args.warmup_seconds,
        "measurement_window_seconds": measurement_window,
        "collection_wall_seconds": round(measurement_elapsed, 3),
        "timeout_seconds": args.timeout_seconds,
        **summarize(rows, measurement_window),
    }
    write_json(output / "summary.json", summary)
    print(json.dumps(summary, indent=2, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
