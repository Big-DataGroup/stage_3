import csv
import json
from pathlib import Path
import pandas as pd
import matplotlib.pyplot as plt

RESULTS_DIR = Path("experiment-results")
OUT_DIR = RESULTS_DIR / "analysis"
OUT_DIR.mkdir(parents=True, exist_ok=True)

rows = []
query_mix_rows = []

for summary_path in sorted(RESULTS_DIR.glob("*/summary.json")):
    folder_name = summary_path.parent.name
    with open(summary_path, "r", encoding="utf-8-sig") as f:
        s = json.load(f)

    s["folder_name"] = folder_name
    meta_path = summary_path.parent / "corpus_meta.json"
    doc_count = None
    if meta_path.exists():
        with open(meta_path, "r", encoding="utf-8-sig") as f:
            doc_count = json.load(f).get("document_count")
    s["document_count"] = doc_count

    csv_path = summary_path.parent / "requests.csv"
    if csv_path.exists():
        df_req = pd.read_csv(csv_path)
        ok = df_req[df_req["success"] == True]
        if not ok.empty:
            s["latency_p50_ms"] = float(ok["latency_ms"].quantile(0.50))
            s["latency_p99_ms"] = float(ok["latency_ms"].quantile(0.99))

            if "result_count" in ok.columns:
                common = ok[ok["result_count"] >= 15]
                rare = ok[ok["result_count"] <= 3]
                for label, sub in [("common_terms", common), ("rare_terms", rare)]:
                    if not sub.empty:
                        query_mix_rows.append({
                            "run_id": folder_name,
                            "design": s["design"],
                            "document_count": doc_count,
                            "concurrency": s["concurrency"],
                            "term_type": label,
                            "requests": len(sub),
                            "mean_results": round(float(sub["result_count"].mean()), 2),
                            "latency_mean_ms": round(float(sub["latency_ms"].mean()), 3),
                            "latency_p95_ms": round(float(sub["latency_ms"].quantile(0.95)), 3),
                        })
    rows.append(s)

df = pd.DataFrame(rows)
df.to_csv(OUT_DIR / "consolidated_summary.csv", index=False)

df_mix = pd.DataFrame(query_mix_rows)
if not df_mix.empty:
    df_mix.to_csv(OUT_DIR / "query_mix_common_vs_rare.csv", index=False)

# 1. Metricas de indexacion
idx_files = sorted(RESULTS_DIR.glob("indexing_metrics_design_*.csv"))
if idx_files:
    df_idx = pd.concat([pd.read_csv(p) for p in idx_files], ignore_index=True)
    df_idx.to_csv(OUT_DIR / "indexing_fixed_batch_metrics.csv", index=False)

# 2. Recursos por proceso Java
res_rows = []
for p in sorted(RESULTS_DIR.glob("process_resources_design_*.csv")):
    with open(p, "r", encoding="utf-8-sig") as f:
        reader = csv.reader(f)
        next(reader, None)
        for r in reader:
            if len(r) >= 9:
                role = "+".join(r[5:len(r)-3])
                res_rows.append({
                    "timestamp": r[0], "design": r[1], "run_id": r[2],
                    "document_count": int(r[3]), "pid": int(r[4]), "process_role": role,
                    "cpu_delta_s": float(r[-3]), "ram_working_set_mb": float(r[-2]), "ram_private_mb": float(r[-1]),
                })

if res_rows:
    df_res = pd.DataFrame(res_rows)
    df_res.to_csv(OUT_DIR / "process_resources_summary.csv", index=False)
    print("\n=== RECURSOS MEDIOS POR PROCESO JAVA ===")
    print(df_res.groupby(["design", "process_role"])[["cpu_delta_s", "ram_working_set_mb", "ram_private_mb"]].mean().round(2).to_string())

# 3. Desglose limpio de eventos internos (solo eventos con metricas de tiempo reales, sin NaN)
internal_events = []
for log_file in sorted(Path("data").rglob("events*")):
    if log_file.is_file():
        # Identifica el directorio raiz del nodo (ej. coord-a-s3, w1-a-s3, etc.)
        node_dir = log_file.parent.parent.name if log_file.parent.name == "logs" else log_file.parent.name
        with open(log_file, "r", encoding="utf-8-sig", errors="ignore") as f:
            for line in f:
                line = line.strip()
                if line.startswith("{"):
                    try:
                        ev = json.loads(line)
                        ev["node_dir"] = node_dir
                        internal_events.append(ev)
                    except json.JSONDecodeError:
                        pass

if internal_events:
    df_ev = pd.DataFrame(internal_events)
    metric_cols = [c for c in ["duration_ms", "build_ms", "download_ms", "since_publish_ms"] if c in df_ev.columns]
    clean_ev = df_ev.dropna(subset=metric_cols, how="all")
    if not clean_ev.empty:
        # Apila las metricas por fila y elimina los nulos: 0 campos vacios en el CSV
        melted = clean_ev.melt(
            id_vars=["node_dir", "event"],
            value_vars=metric_cols,
            var_name="metric",
            value_name="value_ms"
        ).dropna(subset=["value_ms"])

        summary_ev = (
            melted.groupby(["node_dir", "event", "metric"])["value_ms"]
            .agg(count="count", mean_ms="mean", median_ms="median", p95_ms=lambda s: s.quantile(0.95))
            .round(2)
            .reset_index()
        )
        summary_ev.to_csv(OUT_DIR / "internal_events_breakdown.csv", index=False)
        print("\n=== DESGLOSE LIMPIO DE TIEMPOS INTERNOS (0 NULLS) ===")
        print(summary_ev.to_string(index=False))

# 4. Grafica comparativa completa (4 paneles)
fig, axes = plt.subplots(2, 2, figsize=(15, 10))

# Panel 1: Latencia p95 vs Tamano del Corpus (c=8)
scale_df = df[df["folder_name"].str.contains("scale", case=False)].dropna(subset=["document_count"])
if not scale_df.empty:
    for design, grp in scale_df.sort_values("document_count").groupby("design"):
        axes[0, 0].plot(grp["document_count"], grp["latency_p95_ms"], marker="o", linewidth=2, label=f"Design {design}")
    axes[0, 0].set_title("1. Escalabilidad: Latencia p95 vs. Tamaño del Corpus (c=8)")
    axes[0, 0].set_xlabel("Documentos indexados")
    axes[0, 0].set_ylabel("Latencia p95 (ms)")
    axes[0, 0].grid(True, alpha=0.3)
    axes[0, 0].legend()

# Paneles 2 y 3: Barrido de concurrencia
sweep = df[df["folder_name"].str.contains("sweep", case=False)].copy()
if not sweep.empty:
    agg = sweep.groupby(["design", "concurrency"]).agg(
        tps_mean=("throughput_successful_requests_per_second", "mean"),
        tps_std=("throughput_successful_requests_per_second", "std"),
        p95_mean=("latency_p95_ms", "mean"),
        p95_std=("latency_p95_ms", "std"),
    ).reset_index()

    for design, grp in agg.groupby("design"):
        axes[0, 1].errorbar(grp["concurrency"], grp["tps_mean"], yerr=grp["tps_std"].fillna(0), marker="o", capsize=4, linewidth=2, label=f"Design {design}")
        axes[1, 0].errorbar(grp["concurrency"], grp["p95_mean"], yerr=grp["p95_std"].fillna(0), marker="s", capsize=4, linewidth=2, label=f"Design {design}")

    axes[0, 1].set_title("2. Throughput vs. Concurrencia")
    axes[0, 1].set_xlabel("Hilos concurrentes")
    axes[0, 1].set_ylabel("Peticiones exitosas / s")
    axes[0, 1].grid(True, alpha=0.3)
    axes[0, 1].legend()

    axes[1, 0].set_title("3. Latencia p95 vs. Concurrencia")
    axes[1, 0].set_xlabel("Hilos concurrentes")
    axes[1, 0].set_ylabel("Latencia p95 (ms)")
    axes[1, 0].grid(True, alpha=0.3)
    axes[1, 0].legend()

# Panel 4: Terminos comunes vs raros (en barrido de concurrencia)
if not df_mix.empty:
    mix_sweep = df_mix[df_mix["run_id"].str.contains("sweep", case=False)]
    if not mix_sweep.empty:
        piv = mix_sweep.groupby(["design", "term_type"])["latency_mean_ms"].mean().unstack()
        piv.plot(kind="bar", ax=axes[1, 1], rot=0)
        axes[1, 1].set_title("4. Latencia Media: Términos Comunes vs. Raros")
        axes[1, 1].set_xlabel("Arquitectura")
        axes[1, 1].set_ylabel("Latencia media (ms)")
        axes[1, 1].grid(True, axis="y", alpha=0.3)

plt.tight_layout()
plt.savefig(OUT_DIR / "stage3_complete_comparison.png", dpi=150)
print(f"\nAnalisis limpio guardado en: {OUT_DIR}")