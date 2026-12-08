import json
import subprocess
import sys
import tempfile
import threading
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

from analyze_archived_runs import analyze
from chaos_probe import compute_outage_windows, expected_document_visible
from experiment_utils import make_url, percentile, result_document_id, result_items


ROOT = Path(__file__).resolve().parents[2]
EXPERIMENTS = Path(__file__).resolve().parent


class MockApiHandler(BaseHTTPRequestHandler):
    def do_GET(self):
        if self.path.startswith("/api/search"):
            payload = {"results": [
                {"bookId": 1, "title": "Doc", "author": "A", "language": "en", "year": 2024},
                {"bookId": 55, "title": "Fresh doc", "author": "B", "language": "en", "year": 2025},
            ]}
        else:
            payload = {"results": [
                {"document_id": "1", "title": "Doc", "author": "A", "language": "en", "year": 2024},
                {"document_id": "55", "title": "Fresh doc", "author": "B", "language": "en", "year": 2025},
            ]}
        body = json.dumps(payload).encode("utf-8")
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("X-Backend-Node", "mock:8080")
        self.send_header("X-Request-Id", "mock-request")
        self.send_header("X-Index-Version", "42")
        self.end_headers()
        self.wfile.write(body)

    def do_POST(self):
        self.send_response(200)
        self.end_headers()
        self.wfile.write(b'{"status":"updated"}')

    def log_message(self, _format, *_args):
        pass


class ExperimentUtilityTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.server = ThreadingHTTPServer(("127.0.0.1", 0), MockApiHandler)
        cls.server_thread = threading.Thread(target=cls.server.serve_forever, daemon=True)
        cls.server_thread.start()
        cls.base_url = f"http://127.0.0.1:{cls.server.server_port}"

    @classmethod
    def tearDownClass(cls):
        cls.server.shutdown()
        cls.server.server_close()
        cls.server_thread.join()

    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.temp_path = Path(self.temp.name)

    def run_script(self, name, *args):
        result = subprocess.run(
            [sys.executable, str(EXPERIMENTS / name), *map(str, args)],
            cwd=ROOT,
            capture_output=True,
            text=True,
            timeout=10,
        )
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        return result

    def test_make_url_keeps_full_endpoint_when_adding_query(self):
        self.assertEqual(
            make_url("http://gateway:8080/api/search", "", {"q": "distributed search"}),
            "http://gateway:8080/api/search?q=distributed+search",
        )

    def test_make_url_combines_service_root_and_path(self):
        self.assertEqual(
            make_url("http://localhost:7003/", "/search", {"q": "bigdata"}),
            "http://localhost:7003/search?q=bigdata",
        )

    def test_result_items_supports_both_service_response_shapes(self):
        self.assertEqual(result_items([{"bookId": 1}]), [{"bookId": 1}])
        self.assertEqual(result_items({"results": [{"document_id": "1"}]}), [{"document_id": "1"}])

    def test_result_items_rejects_unexpected_schema(self):
        with self.assertRaises(ValueError):
            result_items({"items": []})

    def test_result_document_id_prefers_design_b_and_falls_back_to_design_a(self):
        self.assertEqual(
            result_document_id({"document_id": "b-42", "bookId": 7}),
            "b-42",
        )
        self.assertEqual(
            result_document_id({"document_id": None, "bookId": 42}),
            "42",
        )
        with self.assertRaises(ValueError):
            result_document_id({"title": "No identifier"})

    def test_percentile_uses_nearest_rank(self):
        self.assertEqual(percentile([10, 20, 30, 40], 0.95), 40)
        self.assertIsNone(percentile([], 0.95))

    def test_outage_windows_handle_first_probe_failure_and_recovery(self):
        rows = [
            {"http_success": False, "observed_at": "2026-01-01T00:00:01+00:00"},
            {"http_success": True, "observed_at": "2026-01-01T00:00:03+00:00"},
        ]
        windows = compute_outage_windows(rows)
        self.assertEqual(len(windows), 1)
        self.assertTrue(windows[0]["recovered"])
        self.assertIsNone(windows[0]["bounded_outage_seconds"])

    def test_outage_window_is_bounded_by_last_and_first_success(self):
        rows = [
            {"http_success": True, "observed_at": "2026-01-01T00:00:00+00:00"},
            {"http_success": False, "observed_at": "2026-01-01T00:00:01+00:00"},
            {"http_success": True, "observed_at": "2026-01-01T00:00:03+00:00"},
        ]
        self.assertEqual(compute_outage_windows(rows)[0]["bounded_outage_seconds"], 3.0)

    def test_chaos_probe_detects_stale_search_results(self):
        body = b'{"results":[{"document_id":"new-version"}]}'
        self.assertTrue(expected_document_visible(body, "document_id", "new-version"))
        self.assertFalse(expected_document_visible(body, "document_id", "old-version"))

    def test_search_benchmark_writes_request_log_and_summary(self):
        queries = self.temp_path / "queries.json"
        queries.write_text('[{"q":"test","expected_ids":[1,55]}]', encoding="utf-8")
        output = self.temp_path / "results"
        self.run_script(
            "benchmark.py", "--run-id", "search-smoke", "--design", "A",
            "--base-url", self.base_url, "--queries", queries,
            "--output-dir", output, "--concurrency", "2", "--warmup-seconds", "0",
            "--duration-seconds", "0.1",
        )
        summary = json.loads((output / "search-smoke" / "summary.json").read_text(encoding="utf-8"))
        self.assertTrue((output / "search-smoke" / "requests.csv").is_file())
        self.assertGreater(summary["successful_requests"], 0)
        row = (output / "search-smoke" / "requests.csv").read_text(encoding="utf-8").splitlines()[1]
        self.assertIn("mock-request", row)
        self.assertIn(",42,2,True,", row)

    def test_equivalence_handles_different_document_id_fields(self):
        queries = self.temp_path / "queries.json"
        queries.write_text('[{"q":"test"}]', encoding="utf-8")
        report = self.temp_path / "nested" / "equivalence.json"
        self.run_script(
            "verify_equivalence.py", "--left-url", self.base_url, "--left-path", "/legacy-search",
            "--right-url", self.base_url, "--right-path", "/api/search", "--queries", queries,
            "--compare-fields", "title,author,language,year", "--output", report,
        )
        self.assertTrue(json.loads(report.read_text(encoding="utf-8"))["equivalent"])

    def test_batch_runner_measures_acknowledged_requests(self):
        requests = self.temp_path / "batch.json"
        requests.write_text(
            '[{"method":"POST","path":"/ingest/1"},{"method":"POST","path":"/ingest/2"}]',
            encoding="utf-8",
        )
        output = self.temp_path / "results"
        self.run_script(
            "batch_benchmark.py", "--run-id", "ingestion-smoke", "--design", "A",
            "--operation", "ingestion", "--base-url", self.base_url, "--requests", requests,
            "--output-dir", output, "--concurrency", "2",
        )
        summary = json.loads((output / "ingestion-smoke" / "summary.json").read_text(encoding="utf-8"))
        self.assertEqual(summary["successful_requests"], 2)
        self.assertEqual(summary["batch_size"], 2)

    def test_freshness_records_first_visible_result(self):
        body = self.temp_path / "document.txt"
        body.write_text("test body", encoding="utf-8")
        output = self.temp_path / "results"
        self.run_script(
            "freshness.py", "--run-id", "freshness-smoke", "--design", "A",
            "--update-url", f"{self.base_url}/index/update/55", "--update-body", body,
            "--search-url", f"{self.base_url}/legacy-search", "--query", "fresh",
            "--document-id", "55", "--output-dir", output,
            "--after-index-version", "41",
        )
        summary = json.loads((output / "freshness-smoke" / "summary.json").read_text(encoding="utf-8"))
        self.assertTrue(summary["visible"])
        self.assertGreaterEqual(summary["freshness_ms"], 0)

    def test_freshness_rejects_an_already_visible_document_at_the_old_version(self):
        body = self.temp_path / "document.txt"
        body.write_text("test body", encoding="utf-8")
        output = self.temp_path / "stale-results"
        result = subprocess.run(
            [
                sys.executable, str(EXPERIMENTS / "freshness.py"),
                "--run-id", "freshness-stale", "--design", "A",
                "--update-url", f"{self.base_url}/index/update/55",
                "--update-body", str(body), "--search-url", f"{self.base_url}/legacy-search",
                "--query", "fresh", "--document-id", "55",
                "--after-index-version", "42", "--visibility-timeout-seconds", "0.01",
                "--poll-interval-seconds", "0.001", "--output-dir", str(output),
            ],
            cwd=ROOT,
            capture_output=True,
            text=True,
            timeout=10,
        )
        self.assertEqual(result.returncode, 2, result.stdout + result.stderr)
        summary = json.loads(
            (output / "freshness-stale" / "summary.json").read_text(encoding="utf-8")
        )
        self.assertFalse(summary["visible"])

    def test_archived_run_analyzer_derives_task_throughput_and_labels_scope(self):
        run_dir = self.temp_path / "A-test"
        logs = run_dir / "raw-logs"
        logs.mkdir(parents=True)
        events = [
            {"event": "worker_started", "hostname": "node-1", "worker_id": "node-1-8081"},
            {"event": "task_claimed", "task_id": "ingest-1-1", "type": "INGEST",
             "book_id": 1, "worker_id": "node-1-8081", "ts": "start", "ts_ms": 1000},
            {"event": "task_completed", "task_id": "ingest-1-1", "type": "INGEST",
             "book_id": 1, "worker_id": "node-1-8081", "ts": "end", "ts_ms": 2000},
            {"event": "index_loaded", "since_publish_ms": 120},
            {"event": "search_request", "status": 200, "duration_us": 2500},
        ]
        (logs / "node-1.events.jsonl").write_text(
            "\n".join(json.dumps(event) for event in events), encoding="utf-8"
        )

        summary = analyze(run_dir, self.temp_path / "analysis")

        self.assertEqual(summary["ingestion_and_indexing"][0]["completed_tasks_per_second"], 1.0)
        self.assertEqual(summary["search"]["application_duration_mean_ms"], 2.5)
        self.assertEqual(summary["analysis_type"], "retrospective archived logs; not a controlled benchmark")


if __name__ == "__main__":
    unittest.main()
