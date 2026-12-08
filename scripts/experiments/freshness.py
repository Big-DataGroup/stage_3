import argparse
import json
import time
from pathlib import Path

from experiment_utils import (
    create_run_directory,
    http_request,
    make_url,
    result_document_id,
    result_items,
    utc_now,
    write_csv,
    write_json,
)


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Measure update acknowledgement to first correct search visibility."
    )
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--design", required=True)
    parser.add_argument("--update-url", required=True, help="Full update endpoint URL")
    parser.add_argument("--update-method", default="POST")
    parser.add_argument("--update-body", type=Path, required=True)
    parser.add_argument("--content-type", default="text/plain")
    parser.add_argument("--search-url", required=True, help="Full search endpoint URL")
    parser.add_argument("--query", required=True)
    parser.add_argument("--document-id", required=True)
    parser.add_argument(
        "--id-field",
        default="auto",
        help="Result ID field; auto prefers non-null document_id, then bookId",
    )
    parser.add_argument(
        "--after-index-version",
        type=int,
        help="Require a result from a search index version greater than this baseline",
    )
    parser.add_argument("--expected-field", help="Optional result field to verify updated content")
    parser.add_argument("--expected-value", help="Expected value for --expected-field")
    parser.add_argument("--output-dir", type=Path, default=Path("experiment-results"))
    parser.add_argument("--timeout-seconds", type=float, default=5)
    parser.add_argument("--visibility-timeout-seconds", type=float, default=60)
    parser.add_argument("--poll-interval-seconds", type=float, default=0.25)
    args = parser.parse_args()
    if args.timeout_seconds <= 0 or args.visibility_timeout_seconds <= 0 or args.poll_interval_seconds <= 0:
        parser.error("timeouts and polling interval must be positive")
    if bool(args.expected_field) != (args.expected_value is not None):
        parser.error("--expected-field and --expected-value must be provided together")

    output = create_run_directory(args.output_dir, args.run_id)
    update_body = args.update_body.read_bytes()
    update_response = http_request(
        args.update_url,
        method=args.update_method,
        body=update_body,
        headers={"Content-Type": args.content_type},
        timeout=args.timeout_seconds,
    )
    acknowledged_at = time.monotonic()
    if not update_response["success"]:
        metadata = {
            "run_id": args.run_id,
            "design": args.design,
            "update_acknowledged": False,
            "update_status": update_response["status"],
            "error": update_response["error"],
        }
        write_json(output / "summary.json", metadata)
        print(json.dumps(metadata, indent=2))
        return 1

    acknowledged_at_utc = utc_now()
    rows = []
    visible_at = None
    deadline = acknowledged_at + args.visibility_timeout_seconds
    while time.monotonic() < deadline:
        response = http_request(
            make_url(args.search_url, "", {"q": args.query}),
            timeout=args.timeout_seconds,
        )
        visible = False
        error = response["error"]
        index_version = response["headers"].get("X-Index-Version", "")
        if response["success"]:
            try:
                payload = json.loads(response["body"])
                matches = [
                    item for item in result_items(payload)
                    if result_document_id(item, args.id_field) == args.document_id
                ]
                content_matches = (
                    not args.expected_field
                    or any(item.get(args.expected_field) == args.expected_value for item in matches)
                )
                version_matches = True
                if args.after_index_version is not None:
                    try:
                        version_matches = int(index_version) > args.after_index_version
                    except (TypeError, ValueError):
                        version_matches = False
                visible = bool(matches) and content_matches and version_matches
            except (ValueError, json.JSONDecodeError, UnicodeDecodeError) as exc:
                error = f"invalid search response: {exc}"
        elapsed_ms = round((time.monotonic() - acknowledged_at) * 1000, 3)
        rows.append({
            "run_id": args.run_id,
            "design": args.design,
            "request_id": response["request_id"],
            "observed_at": response["started_at"],
            "status": response["status"],
            "latency_ms": response["latency_ms"],
            "elapsed_since_ack_ms": elapsed_ms,
            "visible": visible,
            "backend_node": response["headers"].get("X-Backend-Node", ""),
            "index_version": index_version,
            "error": error,
        })
        if visible:
            visible_at = elapsed_ms
            break
        time.sleep(args.poll_interval_seconds)

    write_csv(
        output / "freshness.csv",
        rows,
        ["run_id", "design", "request_id", "observed_at", "status", "latency_ms",
         "elapsed_since_ack_ms", "visible", "backend_node", "index_version", "error"],
    )
    summary = {
        "run_id": args.run_id,
        "design": args.design,
        "update_url": args.update_url,
        "update_status": update_response["status"],
        "update_request_id": update_response["request_id"],
        "update_latency_ms": update_response["latency_ms"],
        "update_acknowledged_at": acknowledged_at_utc,
        "search_url": args.search_url,
        "query": args.query,
        "document_id": args.document_id,
        "id_field": args.id_field,
        "after_index_version": args.after_index_version,
        "poll_count": len(rows),
        "visibility_timeout_seconds": args.visibility_timeout_seconds,
        "poll_interval_seconds": args.poll_interval_seconds,
        "freshness_ms": visible_at,
        "freshness_anchor": "successful update HTTP acknowledgement",
        "visible": visible_at is not None,
        "completed_at": utc_now(),
    }
    write_json(output / "summary.json", summary)
    print(json.dumps(summary, indent=2, ensure_ascii=False))
    return 0 if visible_at is not None else 2


if __name__ == "__main__":
    raise SystemExit(main())
