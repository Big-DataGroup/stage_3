import argparse
import json
from pathlib import Path

from experiment_utils import (
    http_request,
    make_url,
    result_document_id,
    result_items,
    search_query_params,
    utc_now,
    write_json,
)


def search_results(base_url: str, path: str, query: dict, timeout: float) -> list[dict]:
    response = http_request(make_url(base_url, path, query), timeout=timeout)
    if not response["success"]:
        raise RuntimeError(f"Search failed ({response['status']}): {response['error']}")
    try:
        return result_items(json.loads(response["body"]))
    except (json.JSONDecodeError, UnicodeDecodeError) as exc:
        raise ValueError(f"Search endpoint returned invalid JSON: {exc}") from exc


def normalized(
    results: list[dict],
    id_field: str,
    compare_fields: list[str],
) -> list[dict]:
    normalized_results = []
    for item in results:
        entry = {"id": result_document_id(item, id_field)}
        for field in compare_fields:
            if field not in item:
                raise ValueError(f"Search result lacks configured comparison field '{field}'")
            entry[field] = item[field]
        normalized_results.append(entry)
    return normalized_results


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Compare search results from two designs for an identical query set."
    )
    parser.add_argument("--left-url", required=True)
    parser.add_argument("--right-url", required=True)
    parser.add_argument("--left-path", default="/api/search")
    parser.add_argument("--right-path", default="/api/search")
    parser.add_argument("--queries", type=Path, required=True)
    parser.add_argument("--left-id-field", default="auto")
    parser.add_argument("--right-id-field", default="auto")
    parser.add_argument("--compare-fields", default="", help="Comma-separated shared result fields")
    parser.add_argument("--require-order", action="store_true")
    parser.add_argument("--timeout-seconds", type=float, default=5)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()

    queries = json.loads(args.queries.read_text(encoding="utf-8"))
    if not isinstance(queries, list) or not queries:
        parser.error("queries must be a non-empty JSON array")
    fields = [field.strip() for field in args.compare_fields.split(",") if field.strip()]
    records = []
    all_equal = True
    for query in queries:
        if not isinstance(query, dict) or not isinstance(query.get("q"), str):
            parser.error("every query must be an object containing a 'q' string")
        left = normalized(
            search_results(
                args.left_url, args.left_path, search_query_params(query), args.timeout_seconds
            ),
            args.left_id_field,
            fields,
        )
        right = normalized(
            search_results(
                args.right_url, args.right_path, search_query_params(query), args.timeout_seconds
            ),
            args.right_id_field,
            fields,
        )
        left_ids = sorted(item["id"] for item in left)
        right_ids = sorted(item["id"] for item in right)
        same_ids = left_ids == right_ids
        same_order = [item["id"] for item in left] == [item["id"] for item in right]
        same_fields = sorted(left, key=lambda item: item["id"]) == sorted(
            right, key=lambda item: item["id"]
        )
        equal = same_ids and same_fields and (same_order or not args.require_order)
        records.append({
            "query": query,
            "left_results": left,
            "right_results": right,
            "same_document_ids": same_ids,
            "same_order": same_order,
            "same_configured_fields": same_fields,
            "equivalent": equal,
        })
        all_equal = all_equal and equal

    report = {
        "checked_at": utc_now(),
        "left_url": args.left_url,
        "right_url": args.right_url,
        "queries_file": str(args.queries),
        "compared_fields": ["id", *fields],
        "require_order": args.require_order,
        "equivalent": all_equal,
        "query_count": len(records),
        "queries": records,
    }
    write_json(args.output, report)
    print(json.dumps({"equivalent": all_equal, "query_count": len(records), "report": str(args.output)}, indent=2))
    return 0 if all_equal else 1


if __name__ == "__main__":
    raise SystemExit(main())
