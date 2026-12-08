import argparse
import csv
import time
from datetime import datetime, timezone
from pathlib import Path

try:
    import psutil
except ImportError as exc:
    raise SystemExit(
        "Missing psutil. Install the experiment dependency with: "
        "python -m pip install -r scripts/experiments/requirements.txt"
    ) from exc

from experiment_utils import create_run_directory


def main() -> int:
    parser = argparse.ArgumentParser(description="Sample host and selected process CPU, RAM and network.")
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--node-id", required=True)
    parser.add_argument("--output-dir", type=Path, default=Path("experiment-results"))
    parser.add_argument("--interval-seconds", type=float, default=1)
    parser.add_argument("--duration-seconds", type=float, required=True)
    parser.add_argument("--pid", type=int, action="append", default=[], help="Repeat for each service PID")
    args = parser.parse_args()
    if args.interval_seconds <= 0 or args.duration_seconds <= 0:
        parser.error("interval and duration must be positive")

    processes = []
    for pid in args.pid:
        try:
            process = psutil.Process(pid)
            process.cpu_percent(None)
            processes.append(process)
        except psutil.NoSuchProcess as exc:
            parser.error(f"process with PID {pid} does not exist")

    output = create_run_directory(args.output_dir, args.run_id)
    path = output / f"metrics-{args.node_id}.csv"
    network_before = psutil.net_io_counters()
    last_sample = time.monotonic()
    end = last_sample + args.duration_seconds
    with path.open("w", newline="", encoding="utf-8") as metrics_file:
        fields = [
            "run_id", "node_id", "host", "observed_at", "cpu_percent",
            "memory_total_bytes", "memory_used_bytes", "memory_available_bytes",
            "network_rx_bytes", "network_tx_bytes", "network_rx_bytes_per_second",
            "network_tx_bytes_per_second", "selected_process_cpu_percent",
            "selected_process_rss_bytes",
        ]
        writer = csv.DictWriter(metrics_file, fieldnames=fields)
        writer.writeheader()
        while time.monotonic() < end:
            time.sleep(min(args.interval_seconds, max(0, end - time.monotonic())))
            now = time.monotonic()
            elapsed = max(now - last_sample, 0.001)
            cpu = psutil.cpu_percent(None)
            memory = psutil.virtual_memory()
            network_after = psutil.net_io_counters()
            process_cpu = 0.0
            process_rss = 0
            for process in processes:
                try:
                    process_cpu += process.cpu_percent(None)
                    process_rss += process.memory_info().rss
                except psutil.NoSuchProcess:
                    continue
            writer.writerow({
                "run_id": args.run_id,
                "node_id": args.node_id,
                "host": __import__("socket").gethostname(),
                "observed_at": datetime.now(timezone.utc).isoformat(timespec="milliseconds"),
                "cpu_percent": cpu,
                "memory_total_bytes": memory.total,
                "memory_used_bytes": memory.used,
                "memory_available_bytes": memory.available,
                "network_rx_bytes": network_after.bytes_recv,
                "network_tx_bytes": network_after.bytes_sent,
                "network_rx_bytes_per_second": round((network_after.bytes_recv - network_before.bytes_recv) / elapsed, 3),
                "network_tx_bytes_per_second": round((network_after.bytes_sent - network_before.bytes_sent) / elapsed, 3),
                "selected_process_cpu_percent": round(process_cpu, 3),
                "selected_process_rss_bytes": process_rss,
            })
            metrics_file.flush()
            network_before = network_after
            last_sample = now
    print(path)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
