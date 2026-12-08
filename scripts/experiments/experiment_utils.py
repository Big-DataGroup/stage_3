import csv
import json
import math
import re
import socket
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from uuid import uuid4


RUN_ID_PATTERN = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,99}$")


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


def create_run_directory(root: Path, run_id: str) -> Path:
    if not RUN_ID_PATTERN.fullmatch(run_id):
        raise ValueError("Run ID must contain only letters, digits, dot, underscore or hyphen")
    output = root / run_id
    output.mkdir(parents=True, exist_ok=False)
    return output


def make_url(base_url: str, path: str, params: dict[str, Any] | None = None) -> str:
    url = base_url if not path else urllib.parse.urljoin(
        base_url.rstrip("/") + "/", path.lstrip("/")
    )
    if params:
        query = urllib.parse.urlencode(params, doseq=True)
        url += ("&" if urllib.parse.urlparse(url).query else "?") + query
    return url


def http_request(
    url: str,
    method: str = "GET",
    body: bytes | None = None,
    headers: dict[str, str] | None = None,
    timeout: float = 5.0,
) -> dict[str, Any]:
    request_id = str(uuid4())
    request_headers = {"X-Request-ID": request_id}
    request_headers.update(headers or {})
    request = urllib.request.Request(
        url,
        data=body,
        headers=request_headers,
        method=method.upper(),
    )
    started_at = utc_now()
    start = __import__("time").perf_counter()
    status = 0
    response_body = b""
    response_headers: Any = {}
    error = ""
    try:
        with urllib.request.urlopen(request, timeout=timeout) as response:
            status = response.status
            response_body = response.read()
            response_headers = response.headers
    except urllib.error.HTTPError as exc:
        status = exc.code
        response_body = exc.read()
        response_headers = exc.headers
        error = "HTTPError"
    except (urllib.error.URLError, TimeoutError, OSError) as exc:
        error = "timeout" if isinstance(exc, TimeoutError) or "timed out" in str(exc).lower() else str(exc)
    elapsed_ms = (__import__("time").perf_counter() - start) * 1000
    return {
        "request_id": response_headers.get("X-Request-Id", request_id),
        "started_at": started_at,
        "latency_ms": round(elapsed_ms, 3),
        "status": status,
        "body": response_body,
        "headers": response_headers,
        "error": error,
        "success": 200 <= status < 300,
    }


def result_items(payload: Any) -> list[dict[str, Any]]:
    if isinstance(payload, list):
        items = payload
    elif isinstance(payload, dict) and isinstance(payload.get("results"), list):
        items = payload["results"]
    else:
        raise ValueError("Search response must be a JSON array or contain a 'results' array")
    if not all(isinstance(item, dict) for item in items):
        raise ValueError("Every search result must be a JSON object")
    return items


def result_document_id(item: dict[str, Any], id_field: str = "auto") -> str:
    if id_field == "auto":
        value = item.get("document_id")
        if value is None:
            value = item.get("bookId")
    else:
        value = item.get(id_field)
    if value is None:
        raise ValueError("Search result has neither a usable document ID nor the configured ID field")
    return str(value)


def search_query_params(query: dict[str, Any]) -> dict[str, Any]:
    allowed = {"q", "author", "language", "year", "offset", "limit"}
    unknown = set(query) - allowed - {"expected_ids"}
    if unknown:
        raise ValueError(f"Unsupported search query field(s): {', '.join(sorted(unknown))}")
    return {key: value for key, value in query.items() if key in allowed and value is not None}


def percentile(values: list[float], percentile_value: float) -> float | None:
    if not values:
        return None
    ordered = sorted(values)
    rank = max(1, math.ceil(percentile_value * len(ordered)))
    return round(ordered[rank - 1], 3)


def write_csv(path: Path, rows: list[dict[str, Any]], fieldnames: list[str]) -> None:
    with path.open("w", newline="", encoding="utf-8") as output:
        writer = csv.DictWriter(output, fieldnames=fieldnames, extrasaction="ignore")
        writer.writeheader()
        writer.writerows(rows)


def write_json(path: Path, value: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(value, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")


def host_name() -> str:
    return socket.gethostname()
