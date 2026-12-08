import argparse
import concurrent.futures
import json
import time
from pathlib import Path

from benchmark import FIELDS, make_record, summarize
from experiment_utils import create_run_directory, host_name, http_request, make_url, utc_now, write_csv, write_json


def load_batch(path: Path) -> list[dict]:
    requests = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(requests, list) or not requests:
        raise ValueError("The batch file must contain a non-empty JSON array")
    for item in requests:
        if not isinstance(item, dict) or not isinstance(item.get("path"), str):
            raise ValueError("Every batch item must include a 'path'")
        if item.get("method", "POST").upper() not in {"GET", "POST", "PUT", "PATCH", "DELETE"}:
            raise ValueError("Unsupported HTTP method in batch")
    return requests


def main() -> int:
    parser = argparse.ArgumentParser(description="Benchmark a finite ingestion or indexing request batch.")
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--design", required=True)
    parser.add_argument("--operation", choices=("ingestion", "indexing"), required=True)
    parser.add_argument("--base-url", required=True)
    parser.add_argument("--requests", type=Path, required=True, help="JSON array of requests")
    parser.add_argument("--output-dir", type=Path, default=Path("experiment-results"))
    parser.add_argument("--concurrency", type=int, default=4)
    parser.add_argument("--timeout-seconds", type=float, default=30)
    parser.add_argument("--worker-id", default="")
    args = parser.parse_args()
    if args.concurrency < 1 or args.timeout_seconds <= 0:
        parser.error("concurrency and timeout must be positive")

    batch = load_batch(args.requests)
    output = create_run_directory(args.output_dir, args.run_id)
    worker_id = args.worker_id or host_name()
    start_utc = utc_now()
    start = time.monotonic()

    def execute(item: dict) -> dict:
        body = item.get("body")
        body_file = item.get("body_file")
        if body is not None and body_file is not None:
            raise ValueError("Use either 'body' or 'body_file' for a request, not both")
        if body_file:
            body = Path(body_file).read_bytes()
        elif isinstance(body, str):
            body = body.encode("utf-8")
        elif body is not None and not isinstance(body, bytes):
            body = json.dumps(body).encode("utf-8")
        headers = item.get("headers", {})
        url = make_url(args.base_url, item["path"], item.get("params"))
        response = http_request(
            url,
            method=item.get("method", "POST"),
            body=body,
            headers=headers,
            timeout=args.timeout_seconds,
        )
        return make_record(args.run_id, args.design, args.operation, worker_id, url, response)

    with concurrent.futures.ThreadPoolExecutor(max_workers=args.concurrency) as executor:
        rows = list(executor.map(execute, batch))
    elapsed = time.monotonic() - start

    write_csv(output / "requests.csv", rows, FIELDS)
    summary = {
        "run_id": args.run_id,
        "design": args.design,
        "operation": args.operation,
        "base_url": args.base_url,
        "host": host_name(),
        "worker_id": worker_id,
        "started_at": start_utc,
        "completed_at": utc_now(),
        "request_manifest": str(args.requests),
        "batch_size": len(batch),
        "concurrency": args.concurrency,
        "measurement_seconds": round(elapsed, 3),
        "acknowledged_operations_per_second": round(
            sum(1 for row in rows if row["success"]) / elapsed, 3
        ),
        **summarize(rows, elapsed),
        "completion_point": "successful HTTP 2xx acknowledgement from the configured endpoint",
    }
    write_json(output / "summary.json", summary)
    print(json.dumps(summary, indent=2, ensure_ascii=False))
    return 0 if all(row["success"] for row in rows) else 1


if __name__ == "__main__":
    raise SystemExit(main())
