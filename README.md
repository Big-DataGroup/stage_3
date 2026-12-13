# Distributed Inverted Index Search Engine — Stage 3

A fault-tolerant distributed search engine over **Project Gutenberg** books, developed in **Java 17** with **Maven**. The system separates the control plane (Coordinator) from the execution plane (Workers with dynamic roles `ingest`, `index`, and `search`) and allows switching between two distributed architectures (**Design A** and **Design B**) from a single executable package (`search-cluster.jar`) while preserving the exact same HTTP query contract.

---

## Architecture and Project Modules

The repository is structured as a multi-module Maven project:

| Module | Responsibility |
| :--- | :--- |
| `cluster-common` | Node configuration (`NodeConfig`), task models (`Assignment`, `TaskType`), index segments (`IndexSegment`), manifests (`IndexManifest`), coordinator HTTP client (`CoordinatorClient`), atomic persistence (`Storage`), and NDJSON event logging. |
| `common` | Shared core domain structures (`DocumentMetadata`, `Posting`), embedded Hazelcast cluster manager with automatic network interface detection (`HazelcastClusterManager`), and dynamic Consul registration (`ConsulServiceRegistry`). |
| `control-module` | **Coordinator** server (`CoordinatorServer`): manages ingestion and indexing task queues, stores raw documents, receives indexed segments, publishes versioned snapshots, and coordinates Hazelcast member discovery. |
| `ingestion-service` | Downloads books from Project Gutenberg (`GutenbergClient`), validates start/end book markers, strips trailing Gutenberg boilerplate while preserving metadata headers, and uploads documents to the coordinator (`IngestionTaskHandler`). |
| `indexing-service` | Extracts metadata (`MetadataParser`: title, author, language, year), tokenizes text (`Tokenizer`), executes common query and filtering logic (`QueryEngine`), and implements segment publishers for both designs. |
| `search-service` | Implements search backends and state synchronization (`LocalIndexReplica` for Design A and `DistributedIndexBackend` for Design B). |
| `worker-node` | Unified entry point (`WorkerNode`), Javalin HTTP server, live dynamic role management (`RoleManager`), Consul integration, and end-to-end integration tests. |
| `benchmarks` | Automated end-to-end benchmarking orchestrator (`run_full_suite.ps1`), concurrent load generator (`benchmark.py`), query workload (`queries.json`), and statistical/visual analysis pipeline (`analyze_results.py`). |

### Comparison Between Design A and Design B

| Feature | Design A (`--design=A`) | Design B (`--design=B`) |
| :--- | :--- | :--- |
| **Index Storage** | Full local in-memory replica synchronized via compressed snapshots (`.json.gz`) published by the Coordinator. | Inverted index and metadata partitioned in distributed memory via **Hazelcast** `IMap` structures with cross-node backups. |
| **Network Discovery** | Workers periodically poll the Coordinator (`--coordinator`) to fetch new index versions. | Each worker automatically detects its outbound IP toward `--coordinator` (ignoring virtual interfaces) and discovers TCP/IP peers through the Coordinator without editing XML files. |
| **Consistency** | Eventual per version (`version` + SHA-256 snapshot integrity verification). | Distributed across the Hazelcast cluster; each node transparently routes queries and partition reads. |
| **Fault Tolerance & Recovery** | Each node keeps a local disk copy (`current.manifest.json` and `vN.json.gz`) and fetches updates on startup. | If a worker fails, Hazelcast promotes backups with zero data loss. If all workers fail, a new node automatically rebuilds the index from the Coordinator's latest snapshot. |
| **Search Contract** | Shared `QueryEngine`: results, `bookId` sorting, filters, and pagination identical to Design B. | Shared `QueryEngine`: results, `bookId` sorting, filters, and pagination identical to Design A. |

---

## Requirements and Build

* **Java JDK 17** or higher.
* **Apache Maven 3.9+**.
* **PowerShell 7+** (Windows) to run the automated Stage 3 benchmark suite (`benchmarks/run_full_suite.ps1`).
* **Python 3.10+** (`pandas` and `matplotlib` required for `benchmarks/analyze_results.py`; `scripts/reconcile.py` and `scripts/collect_run.py` use only the Python standard library).
* Internet access to download real books from `https://www.gutenberg.org` during manual runs and benchmarks (automated unit/integration tests use a local mock HTTP server).

To compile all modules, run the full unit and integration test suite, and build the unified executable JAR:

```bash
mvn clean test package
```

Once `BUILD SUCCESS` completes, the single artifact required to deploy any node is:

```text
worker-node/target/search-cluster.jar
```

---

## Startup Parameters (`search-cluster.jar`)

The same JAR starts either the Coordinator or any Worker depending on the provided CLI flags (or equivalent environment variables):

| CLI Flag | Environment Variable | Values / Format | Description |
| :--- | :--- | :--- | :--- |
| `--role` | `SE_ROLE` | `coordinator` or list (`ingest,index,search`) | Defines whether the process runs as the Coordinator or as a Worker with one or more active roles. |
| `--design` | `SE_DESIGN` | `A` \| `B` | Selects the Worker architecture (`A` = replicated snapshots, `B` = Hazelcast partitioned index). |
| `--port` | `SE_PORT` | TCP port (default `7000` coord, `8081` worker) | HTTP port on which the node listens. |
| `--coordinator` | `SE_COORDINATOR_URL` | URL (e.g., `http://10.22.1.10:7000`) | Coordinator address (required on Worker nodes). |
| `--consul-host` | `SE_CONSUL_HOST` | Host or URL (e.g., `10.22.1.10:8500`) | *(Optional)* Dynamically registers the worker in Consul as `search-service` while the `SEARCH` role is active. |
| `--data-dir` | `SE_DATA_DIR` | Directory path (e.g., `data/w1`) | Local directory where the node persists documents, snapshots, and event logs (`logs/events.jsonl`). |
| `--gutenberg-url` | `SE_GUTENBERG_URL` | Base URL (default `https://www.gutenberg.org`) | Allows pointing to a local mirror in offline environments. |

> **Note on Hazelcast (`--design=B`):** The JAR embeds the base configuration (`search-cluster-design-b`) and automatically configures both the physical network interface and the TCP/IP member list via the Coordinator. To override advanced Hazelcast parameters, set `HAZELCAST_CONFIG=/path/to/hazelcast.xml`.

---

## HTTP Endpoints Reference

### Public Search API (Nodes with `SEARCH` role)

* **`GET /api/search`**
  * **Query parameters:**
    * `q` *(required)*: search term (non-empty).
    * `author` *(optional)*: case-insensitive partial filter on author.
    * `language` *(optional)*: case-insensitive exact filter on language (e.g., `English`).
    * `year` *(optional)*: publication year (`1`–`3000`).
    * `offset` *(optional, default `0`)*: pagination offset (`>= 0`).
    * `limit` *(optional, default `20`)*: maximum results per page (`1`–`100`).
  * **Response headers:** `X-Request-Id`, `X-Backend-Node`, `X-Index-Version`.
  * **Sample response (`200 OK`):**
    ```json
    {
      "query": "rabbit",
      "filters": {},
      "total": 1,
      "offset": 0,
      "limit": 20,
      "results": [
        {
          "bookId": 11,
          "title": "Alice's Adventures in Wonderland",
          "author": "Lewis Carroll",
          "language": "English",
          "year": 2008
        }
      ]
    }
    ```

### Internal Control and Observability API

* **`GET /internal/health/ready`**: Returns `200 OK` when the node has loaded/synchronized the index and is ready to serve queries (`503` otherwise).
* **`POST /internal/ingest`**: Triggers download and ingestion of one or more books (`{"book_ids":[11,84]}`).
* **`POST /internal/index`**: Triggers indexing of already stored books (`{"book_ids":[11,84]}`). Ingestion automatically chains indexing upon completion.
* **`GET /internal/roles`** / **`PUT /internal/roles`**: Queries or dynamically reconfigures worker roles (`{"roles":"index,search"}`) without restarting the process.
* **`GET /internal/index/status`**: Reports active design, index version, indexed documents, total terms (Design B), or snapshot SHA-256 hash (Design A).
* **`GET /internal/cluster/partitions`**: Shows partition topology and owners in the Hazelcast ring (Design B) or the active snapshot version (Design A).
* **`GET /internal/cluster/hazelcast-members`** / **`POST /internal/cluster/hazelcast-members`**: Registry of active Hazelcast cluster IPs managed by the Coordinator.
* **`GET /internal/inventory?verify=true`**: Full Coordinator inventory with on-disk checksum verification (used by `scripts/reconcile.py`).
* **`GET /internal/events`**: Streams structured node events in `application/x-ndjson` format.

---

## Automated Benchmark Suite & Stage 3 Experimental Analysis

To evaluate **Design A** vs. **Design B** under reproducible laboratory conditions and address all Stage 2 performance measurement requirements, the repository provides an automated benchmarking and post-processing pipeline under `benchmarks/` and `experiment-results/`.

### 1. Running the Automated Suite (`benchmarks/run_full_suite.ps1`)

Install Python analysis dependencies:
```bash
pip install pandas matplotlib
```

Execute the ~30-minute benchmark suite for each architecture against the active cluster:
```powershell
.\benchmarks\run_full_suite.ps1 -Design A
.\benchmarks\run_full_suite.ps1 -Design B
```

Each suite run automatically performs:
1. **Corpus Scalability Sweep (`c = 8`):** Scales the indexed corpus in steps (`50`, `150`, `250`, `350` target documents), logging exact `document_count` metadata per run (`corpus_meta.json`).
2. **Fixed-Batch Indexing Probes (`25` books per batch):** Measures end-to-end indexing and publication latency (`apply_and_publish_ms`) and publication throughput (`publish_rate_docs_per_sec`) into `experiment-results/indexing_metrics_design_*.csv`.
3. **Concurrency Sweep (`c = 1, 2, 4, 8, 16, 32`):** Runs repeated load phases using `benchmarks/benchmark.py` and `benchmarks/queries.json` to compute mean and standard deviation across runs.
4. **Query Selectivity Separation:** Classifies queries by `result_count` into **common terms** (`result_count >= 15`) and **rare terms** (`result_count <= 3`).
5. **Per-Process Resource Sampling:** Periodically captures cumulative CPU time (`cpu_delta_s`) and memory footprint (`ram_working_set_mb`, `ram_private_mb`) per JVM PID (`coordinator` vs. `workers`) into `experiment-results/process_resources_design_*.csv`.

### 2. Regenerating Tables and Figures (`benchmarks/analyze_results.py`)

```bash
python benchmarks/analyze_results.py
```

This script aggregates all run summaries, resource logs, fixed-batch indexing logs, and internal NDJSON event timelines (`logs/events.jsonl`) into `experiment-results/analysis/`:

* `stage3_complete_comparison.png`: 4-panel visual comparison covering (1) *p95* latency vs. corpus size, (2) throughput vs. concurrency, (3) *p95* latency vs. concurrency, and (4) mean latency for common vs. rare terms.
* `consolidated_summary.csv`: Per-run metrics (`document_count`, `concurrency`, `throughput_successful_requests_per_second`, `latency_p50_ms`, `latency_p95_ms`, `latency_p99_ms`).
* `query_mix_common_vs_rare.csv`: Latency and result count comparison between frequent and rare search terms.
* `indexing_fixed_batch_metrics.csv`: Consolidated 25-book batch indexing latencies and `docs/s` publication rates.
* `process_resources_summary.csv`: Mean CPU and RAM consumption grouped by design and process role.
* `internal_events_breakdown.csv`: Null-free statistical breakdown (`count`, `mean_ms`, `median_ms`, `p95_ms`) of internal Search and Indexing phases.

> **Note on raw traffic logs:** Individual request-level CSV traces (`requests.csv`, ~889 MB across all runs) and local corpus storage (`data/`) are excluded via `.gitignore` to keep the repository lightweight and fast to clone; all per-run `summary.json`, `corpus_meta.json`, and consolidated analysis CSVs are versioned in `experiment-results/`.

### 3. Key Lab Findings (Internal Search & Indexing Breakdown)

From `experiment-results/analysis/internal_events_breakdown.csv`:

| Internal Event / Phase | Metric | Mean Latency | Architectural Takeaway |
| :--- | :--- | :---: | :--- |
| **`task_completed`** (Download + storage) | `duration_ms` | **2,092.60 ms** | Primary ingestion bottleneck caused by external HTTP network I/O (fetching books from Gutenberg). |
| **`index_published`** (Global snapshot build) | `build_ms` | **754.03 ms** | Coordinator time required to serialize and publish a new global snapshot in Design A. |
| **`index_loaded`** (LAN transfer) | `download_ms` | **15.37 ms** | Local network transfer overhead between nodes is negligible. |
| **`index_loaded`** (In-memory deserialization) | `build_ms` | **471.22 ms** | Accounts for >96% of worker index-loading time after receiving a manifest update in Design A. |
| **`index_loaded`** (Visibility lag) | `since_publish_ms` | **761.49 ms** | Mean eventual-consistency propagation window from manifest publication until query availability. |

---

## Step-by-Step Guide to Verify Everything Locally

Follow these steps in order to validate compilation, **Design B** (clustering, search parity, dynamic role switching, node failure, and recovery from scratch), and **Design A**.

### Step 0: Build and Run Automated Tests

```bash
mvn clean test package
```

Verify that all modules finish with `SUCCESS` (including `DesignBIntegrationTest` and `DesignBRecoveryIntegrationTest`) and that `worker-node/target/search-cluster.jar` exists.

---

### Step 1: Start a Local Cluster in Design B (Coordinator + 2 Workers)

Three independent processes are launched:
* **Coordinator** on port `8080`.
* **Worker 1 (`W1`)** on port `8081` with all roles (`ingest,index,search`).
* **Worker 2 (`W2`)** on port `8082` dedicated to query serving (`search`).

**Linux / macOS (Bash):**
```bash
rm -rf local-test && mkdir -p local-test
JAR="worker-node/target/search-cluster.jar"

java -jar "$JAR" --role=coordinator --port=8080 --data-dir=local-test/coord > local-test/coord.log 2>&1 &
sleep 2

java -jar "$JAR" --design=B --role=ingest,index,search --port=8081 --coordinator=http://127.0.0.1:8080 --data-dir=local-test/w1 > local-test/w1.log 2>&1 &
java -jar "$JAR" --design=B --role=search --port=8082 --coordinator=http://127.0.0.1:8080 --data-dir=local-test/w2 > local-test/w2.log 2>&1 &

# Wait ~8 seconds for Hazelcast to form the 2-member cluster (ports 5701 and 5702)
sleep 8

curl -s http://127.0.0.1:8081/internal/roles && echo
curl -s http://127.0.0.1:8082/internal/roles && echo
```

**Windows (PowerShell):**
```powershell
Remove-Item -Recurse -Force local-test -ErrorAction SilentlyContinue
New-Item -ItemType Directory -Force local-test | Out-Null
$jar = "worker-node\target\search-cluster.jar"

Start-Process java -ArgumentList "-jar", $jar, "--role=coordinator", "--port=8080", "--data-dir=local-test\coord" -RedirectStandardOutput local-test\coord.log -RedirectStandardError local-test\coord.err.log -WindowStyle Hidden
Start-Sleep -Seconds 2

Start-Process java -ArgumentList "-jar", $jar, "--design=B", "--role=ingest,index,search", "--port=8081", "--coordinator=http://127.0.0.1:8080", "--data-dir=local-test\w1" -RedirectStandardOutput local-test\w1.log -RedirectStandardError local-test\w1.err.log -WindowStyle Hidden
Start-Process java -ArgumentList "-jar", $jar, "--design=B", "--role=search", "--port=8082", "--coordinator=http://127.0.0.1:8080", "--data-dir=local-test\w2" -RedirectStandardOutput local-test\w2.log -RedirectStandardError local-test\w2.err.log -WindowStyle Hidden

Start-Sleep -Seconds 8

(Invoke-WebRequest -Uri "http://127.0.0.1:8081/internal/roles" -UseBasicParsing).Content
(Invoke-WebRequest -Uri "http://127.0.0.1:8082/internal/roles" -UseBasicParsing).Content
```

**Expected output:**
* `8081` returns `{"roles":["INDEX","INGEST","SEARCH"]}`.
* `8082` returns `{"roles":["SEARCH"]}`.

---

### Step 2: Ingest, Index, and Query Real Books in Design B

Download and index books **11** (*Alice's Adventures in Wonderland*) and **84** (*Frankenstein*) from Project Gutenberg, and verify that both nodes return the exact same JSON.

**Linux / macOS (Bash):**
```bash
curl -s -X POST http://127.0.0.1:8081/internal/ingest -H "Content-Type: application/json" -d '{"book_ids":[11,84]}' && echo

until [ "$(curl -s -o /dev/null -w '%{http_code}' http://127.0.0.1:8081/internal/health/ready)" = "200" ] && \
      [ "$(curl -s -o /dev/null -w '%{http_code}' http://127.0.0.1:8082/internal/health/ready)" = "200" ]; do
  sleep 1
done

curl -s http://127.0.0.1:8082/internal/index/status && echo
curl -s http://127.0.0.1:8082/internal/cluster/partitions && echo

S1=$(curl -s "http://127.0.0.1:8081/api/search?q=rabbit")
S2=$(curl -s "http://127.0.0.1:8082/api/search?q=rabbit")
[ "$S1" = "$S2" ] && echo "OK: Identical results between W1 and W2"
echo "$S1"

curl -s "http://127.0.0.1:8082/api/search?q=monster&author=Shelley&language=English" && echo
```

**Windows (PowerShell):**
```powershell
Invoke-RestMethod -Uri "http://127.0.0.1:8081/internal/ingest" -Method Post -ContentType "application/json" -Body '{"book_ids":[11,84]}'

do {
    Start-Sleep -Seconds 1
    $r1 = try { (Invoke-WebRequest -Uri "http://127.0.0.1:8081/internal/health/ready" -UseBasicParsing).StatusCode } catch { 0 }
    $r2 = try { (Invoke-WebRequest -Uri "http://127.0.0.1:8082/internal/health/ready" -UseBasicParsing).StatusCode } catch { 0 }
} while ($r1 -ne 200 -or $r2 -ne 200)

(Invoke-WebRequest -Uri "http://127.0.0.1:8082/internal/index/status" -UseBasicParsing).Content
(Invoke-WebRequest -Uri "http://127.0.0.1:8082/internal/cluster/partitions" -UseBasicParsing).Content

$s1 = (Invoke-WebRequest -Uri "http://127.0.0.1:8081/api/search?q=rabbit" -UseBasicParsing).Content
$s2 = (Invoke-WebRequest -Uri "http://127.0.0.1:8082/api/search?q=rabbit" -UseBasicParsing).Content
"Identical results between W1 and W2: $($s1 -eq $s2)"
$s1

(Invoke-WebRequest -Uri "http://127.0.0.1:8082/api/search?q=monster&author=Shelley&language=English" -UseBasicParsing).Content
```

**Expected output:**
* `/internal/index/status` reports `"design":"B"`, `"ready":true`, `"version":2`, `"cluster_members":2`, and `"documents":{"11":"indexed","84":"indexed"}`.
* `W1` and `W2` return the exact same JSON payload.

---

### Step 3: Dynamic Role Switching and Fault Tolerance (Design B)

Reconfigure `W2` roles live via `PUT /internal/roles` and abruptly terminate `W1` (`--port=8081`) to verify that Hazelcast keeps all terms and documents available on `W2`.

**Linux / macOS (Bash):**
```bash
curl -s -X PUT http://127.0.0.1:8082/internal/roles -H "Content-Type: application/json" -d '{"roles":"index,search"}' && echo

pkill -f -- "--port=8081"
sleep 3

curl -s http://127.0.0.1:8082/internal/index/status && echo
curl -s "http://127.0.0.1:8082/api/search?q=rabbit" && echo
curl -s "http://127.0.0.1:8082/api/search?q=frankenstein" && echo
```

**Windows (PowerShell):**
```powershell
Invoke-RestMethod -Uri "http://127.0.0.1:8082/internal/roles" -Method Put -ContentType "application/json" -Body '{"roles":"index,search"}'
(Invoke-WebRequest -Uri "http://127.0.0.1:8082/internal/roles" -UseBasicParsing).Content

Get-CimInstance Win32_Process -Filter "Name = 'java.exe'" |
    Where-Object { $_.CommandLine -like "*--port=8081*" } |
    ForEach-Object { Stop-Process -Id $_.ProcessId -Force }
Start-Sleep -Seconds 3

(Invoke-WebRequest -Uri "http://127.0.0.1:8082/internal/index/status" -UseBasicParsing).Content
(Invoke-WebRequest -Uri "http://127.0.0.1:8082/api/search?q=rabbit" -UseBasicParsing).Content
(Invoke-WebRequest -Uri "http://127.0.0.1:8082/api/search?q=frankenstein" -UseBasicParsing).Content
```

**Expected output:**
* `/internal/roles` on `8082` returns `{"roles":["SEARCH","INDEX"]}`.
* After `W1` fails, `/internal/index/status` on `8082` shows `"cluster_members":1` and both books (`11` and `84`) continue serving results with zero data loss.

---

### Step 4: Total Worker Outage and Automatic Recovery (Design B)

Stop `W2` (`--port=8082`) as well so no Hazelcast members remain alive, and start a brand-new node **`W3`** (`--port=8083`) with an empty data directory to verify full index recovery from the Coordinator's snapshots.

**Linux / macOS (Bash):**
```bash
pkill -f -- "--port=8082"
sleep 2

java -jar "worker-node/target/search-cluster.jar" --design=B --role=search --port=8083 --coordinator=http://127.0.0.1:8080 --data-dir=local-test/w3 > local-test/w3.log 2>&1 &

until [ "$(curl -s -o /dev/null -w '%{http_code}' http://127.0.0.1:8083/internal/health/ready)" = "200" ]; do
  sleep 1
done

curl -s http://127.0.0.1:8083/internal/index/status && echo
curl -s "http://127.0.0.1:8083/api/search?q=rabbit" && echo
curl -s "http://127.0.0.1:8083/api/search?q=frankenstein" && echo
```

**Windows (PowerShell):**
```powershell
Get-CimInstance Win32_Process -Filter "Name = 'java.exe'" |
    Where-Object { $_.CommandLine -like "*--port=8082*" } |
    ForEach-Object { Stop-Process -Id $_.ProcessId -Force }
Start-Sleep -Seconds 2

$jar = "worker-node\target\search-cluster.jar"
Start-Process java -ArgumentList "-jar", $jar, "--design=B", "--role=search", "--port=8083", "--coordinator=http://127.0.0.1:8080", "--data-dir=local-test\w3" -RedirectStandardOutput local-test\w3.log -RedirectStandardError local-test\w3.err.log -WindowStyle Hidden

do {
    Start-Sleep -Seconds 1
    $r3 = try { (Invoke-WebRequest -Uri "http://127.0.0.1:8083/internal/health/ready" -UseBasicParsing).StatusCode } catch { 0 }
} while ($r3 -ne 200)

(Invoke-WebRequest -Uri "http://127.0.0.1:8083/internal/index/status" -UseBasicParsing).Content
(Invoke-WebRequest -Uri "http://127.0.0.1:8083/api/search?q=rabbit" -UseBasicParsing).Content
(Invoke-WebRequest -Uri "http://127.0.0.1:8083/api/search?q=frankenstein" -UseBasicParsing).Content
```

**Expected output:**
* `W3` becomes `"ready":true` with `"version":2`, `"indexed_terms":8033`, and both documents restored without re-downloading or re-indexing.

---

### Step 5: Validate Design A with the Same `search-cluster.jar`

Stop the Design B cluster and launch a clean `--design=A` environment to verify versioned snapshot synchronization and exact response parity.

**Linux / macOS (Bash):**
```bash
pkill -f "search-cluster.jar" || true
rm -rf local-test && mkdir -p local-test
JAR="worker-node/target/search-cluster.jar"

java -jar "$JAR" --role=coordinator --port=8090 --data-dir=local-test/coordA > local-test/coordA.log 2>&1 &
sleep 2
java -jar "$JAR" --design=A --role=ingest,index,search --port=8091 --coordinator=http://127.0.0.1:8090 --data-dir=local-test/wA > local-test/wA.log 2>&1 &
sleep 2

curl -s -X POST http://127.0.0.1:8091/internal/ingest -H "Content-Type: application/json" -d '{"book_ids":[11,84]}' && echo

until curl -s http://127.0.0.1:8091/internal/index/status | grep -q '"version":2'; do
  sleep 1
done

curl -s http://127.0.0.1:8091/internal/index/status && echo
curl -s "http://127.0.0.1:8091/api/search?q=rabbit" && echo
curl -s "http://127.0.0.1:8091/api/search?q=monster&author=Shelley&language=English" && echo
```

**Windows (PowerShell):**
```powershell
Get-CimInstance Win32_Process -Filter "Name = 'java.exe'" |
    Where-Object { $_.CommandLine -like "*search-cluster.jar*" } |
    ForEach-Object { Stop-Process -Id $_.ProcessId -Force }

Start-Sleep -Seconds 1
Remove-Item -Recurse -Force local-test -ErrorAction SilentlyContinue
New-Item -ItemType Directory -Force local-test | Out-Null

$jar = "worker-node\target\search-cluster.jar"
Start-Process java -ArgumentList "-jar", $jar, "--role=coordinator", "--port=8090", "--data-dir=local-test\coordA" -RedirectStandardOutput local-test\coordA.log -RedirectStandardError local-test\coordA.err.log -WindowStyle Hidden
Start-Sleep -Seconds 2
Start-Process java -ArgumentList "-jar", $jar, "--design=A", "--role=ingest,index,search", "--port=8091", "--coordinator=http://127.0.0.1:8090", "--data-dir=local-test\wA" -RedirectStandardOutput local-test\wA.log -RedirectStandardError local-test\wA.err.log -WindowStyle Hidden
Start-Sleep -Seconds 2

Invoke-RestMethod -Uri "http://127.0.0.1:8091/internal/ingest" -Method Post -ContentType "application/json" -Body '{"book_ids":[11,84]}'

do {
    Start-Sleep -Seconds 1
    $statusA = try { (Invoke-WebRequest -Uri "http://127.0.0.1:8091/internal/index/status" -UseBasicParsing).Content } catch { "" }
} while ($statusA -notlike '*"version":2*')

$statusA
(Invoke-WebRequest -Uri "http://127.0.0.1:8091/api/search?q=rabbit" -UseBasicParsing).Content
(Invoke-WebRequest -Uri "http://127.0.0.1:8091/api/search?q=monster&author=Shelley&language=English" -UseBasicParsing).Content
```

---

### Step 6: Clean Up Local Processes

**Linux / macOS (Bash):**
```bash
pkill -f "search-cluster.jar" || true
rm -rf local-test
```

**Windows (PowerShell):**
```powershell
Get-CimInstance Win32_Process -Filter "Name = 'java.exe'" |
    Where-Object { $_.CommandLine -like "*search-cluster.jar*" } |
    ForEach-Object { Stop-Process -Id $_.ProcessId -Force }
Remove-Item -Recurse -Force local-test -ErrorAction SilentlyContinue
```

---

## Multi-Machine Lab Deployment (2-PC Topology) and Evidence Collection

In our laboratory setup, the distributed cluster was deployed across **two physical machines** over the local network: **PC 1** hosted both the **Coordinator** and **Worker 1** (in separate JVM processes and ports), while **PC 2** hosted **Worker 2**. Copy **`search-cluster.jar`** to both machines and ensure that the configured HTTP ports (`7000`, `8081`, `8082`) and TCP port **`5701`** (Hazelcast intra-cluster communication) are open.

### 1. Starting Nodes Across the 2 Lab Machines

Assuming **PC 1** (`10.22.1.10`) runs the **Coordinator** (`7000`) and **Worker 1** (`8081`), while **PC 2** (`10.22.1.11`) runs **Worker 2** (`8082`):

* **On PC 1 — Process 1 (Coordinator):**
  ```bash
  java -jar search-cluster.jar --role=coordinator --port=7000 --data-dir=data/coord
  ```

* **On PC 1 — Process 2 (Worker 1 — Design B with all roles):**
  ```bash
  java -jar search-cluster.jar --design=B --role=ingest,index,search --port=8081 --coordinator=http://10.22.1.10:7000 --data-dir=data/w1
  ```

* **On PC 2 — Process 1 (Worker 2 — Design B with all roles):**
  ```bash
  java -jar search-cluster.jar --design=B --role=ingest,index,search --port=8082 --coordinator=http://10.22.1.10:7000 --data-dir=data/w2
  ```

*(To evaluate **Design A** on the same 2 machines, replace `--design=B` with `--design=A` and use clean `--data-dir` directories).*

### 2. Nginx Load Balancer and Consul (Optional Edge Gateway)

When using Consul and `consul-template` together with `deploy/design_b/nginx.conf.ctmpl`:
1. Pass `--consul-host=10.22.1.10:8500` when starting each Worker. Each node automatically registers its physical IP and port under `search-service` while `SEARCH` is active, and deregisters itself when the role is removed or the process stops.
2. The Nginx gateway exposes only `/api/search` on port `8080` and blocks any external access to `/internal/` (`403 Forbidden`).

### 3. Integrity Reconciliation and Run Archiving (`scripts/`)

To verify zero data loss, zero index divergence, and zero duplicate work across a load test or node failure, and archive evidence into `docs/evidence/runs/`:

```bash
# 1. Capture cluster state before, during, and after injecting a failure
python3 scripts/reconcile.py snapshot --label before --coordinator http://10.22.1.10:7000 --workers http://10.22.1.10:8081,http://10.22.1.11:8082 --out evidence
# ... inject node failure or role change and wait for recovery ...
python3 scripts/reconcile.py snapshot --label during --coordinator http://10.22.1.10:7000 --workers http://10.22.1.10:8081,http://10.22.1.11:8082 --out evidence
python3 scripts/reconcile.py snapshot --label after  --coordinator http://10.22.1.10:7000 --workers http://10.22.1.10:8081,http://10.22.1.11:8082 --out evidence

# 2. Generate the reconciliation report (exit code 0 = no data loss or divergence)
python3 scripts/reconcile.py report "evidence/*.json" --out evidence/reconciliation.md

# 3. Collect logs/events.jsonl across all nodes under data/ and archive the run
python3 scripts/collect_run.py --run-id B-20261210-1 --design B --note "2-PC multi-machine test with worker failure"
```

---

## Repository, Demonstration Video & Team

* **GitHub Repository:** [https://github.com/Big-DataGroup/stage_3](https://github.com/Big-DataGroup/stage_3)
* **Demonstration Video:** [Stage 3 Lab Deployment, Fault Tolerance & Benchmark Demo]([https://www.youtube.com/watch?v=yoNgDqEnxOk](https://www.youtube.com/watch?v=G7dse4o6CDI))
* **Team (`Big Data Group`):**
    * Daniela Martel Valido
    * Javier Guerra Redondo
    * Alejandro Morales Monroy
