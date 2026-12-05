#!/usr/bin/env python3
"""Archiva una ejecucion como evidencia reproducible. Solo libreria estandar.

Copia los logs en bruto de cada nodo, genera la matriz nodo-por-tarea de esa
ejecucion, recoge los informes de reconciliacion y escribe un RUN.md con el
identificador de ejecucion, el commit, los hosts y el checksum de cada fichero.
Ademas anade una fila a INDEX.md: el mapa "run id -> ficheros" que pide el
enunciado para enlazar cada cifra del informe con su evidencia.

Uso (desde la raiz del repo, con el cluster de la prueba ya parado o aun en marcha):
  python scripts/collect_run.py --run-id A-20261205-1 --design A \
      --note "caida del worker 8081 durante la indexacion"

Antes de una prueba importante conviene vaciar data/ y evidence/ para que la
ejecucion archivada contenga solo esa prueba.
"""
import argparse
import glob
import hashlib
import json
import platform
import re
import shutil
import subprocess
import sys
from datetime import datetime, timezone
from pathlib import Path

HERE = Path(__file__).resolve().parent


def sha256(path):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def git(*args):
    try:
        out = subprocess.run(["git", *args], capture_output=True, text=True, timeout=10,
                             cwd=HERE.parent)
        return out.stdout.strip() if out.returncode == 0 else ""
    except Exception:  # noqa: BLE001 - git puede no estar instalado
        return ""


def hosts_in(paths):
    hosts = set()
    for p in paths:
        for line in Path(p).read_text(encoding="utf-8", errors="replace").splitlines():
            if line.startswith("{") and '"hostname"' in line:
                try:
                    hosts.add(json.loads(line)["hostname"])
                except (json.JSONDecodeError, KeyError):
                    pass
    return sorted(hosts)


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--run-id", required=True, help="ej. A-20261205-1 (letras, digitos, guiones)")
    parser.add_argument("--design", default="A")
    parser.add_argument("--logs", default="data/*/logs/events.jsonl")
    parser.add_argument("--evidence", default="evidence", help="carpeta con fotos e informes de reconciliacion")
    parser.add_argument("--out", default="docs/evidence/runs")
    parser.add_argument("--note", default="", help="que se hizo en esta ejecucion (fallo inducido, carga...)")
    parser.add_argument("--force", action="store_true", help="sobrescribir una ejecucion existente")
    args = parser.parse_args()

    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_-]*", args.run_id):
        print("run-id solo admite letras, digitos, guiones y guion bajo", file=sys.stderr)
        return 2
    dest = Path(args.out) / args.run_id
    if dest.exists() and not args.force:
        print(f"{dest} ya existe; usa otro run-id o --force", file=sys.stderr)
        return 2
    logs = sorted(glob.glob(args.logs))
    if not logs:
        print(f"No hay logs en {args.logs}", file=sys.stderr)
        return 2
    if dest.exists():
        shutil.rmtree(dest)

    raw = dest / "raw-logs"
    raw.mkdir(parents=True)
    copied = []
    for log in logs:
        node = Path(log).parent.parent.name          # data/<nodo>/logs/events.jsonl
        target = raw / f"{node}.events.jsonl"
        shutil.copy2(log, target)
        copied.append(target)

    matrix_exit = subprocess.run(
        [sys.executable, str(HERE / "node_task_matrix.py"),
         "--logs", str(raw / "*.events.jsonl"), "--last-run",
         "--out", str(dest / "node-task-matrix")],
        capture_output=True, text=True).returncode

    reconciliation = []
    ev = Path(args.evidence)
    if ev.is_dir():
        recon = dest / "reconciliation"
        for f in sorted(ev.iterdir()):
            if f.is_file() and f.suffix in (".json", ".md", ".csv") and not f.name.startswith("node-task-matrix"):
                recon.mkdir(exist_ok=True)
                shutil.copy2(f, recon / f.name)
                reconciliation.append(recon / f.name)

    commit = git("rev-parse", "HEAD")
    dirty = bool(git("status", "--porcelain"))
    files = sorted(p for p in dest.rglob("*") if p.is_file() and p.name != "RUN.md")
    now = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
    hosts = hosts_in(copied)

    lines = [f"# Ejecucion {args.run_id}", "",
             f"- Fecha de archivo (UTC): {now}",
             f"- Diseno: {args.design}",
             f"- Commit: `{commit or 'desconocido'}`" + (" (con cambios sin commitear)" if dirty else ""),
             f"- Hosts fisicos en los logs: {', '.join(hosts) or 'ninguno'} ({len(hosts)})",
             f"- Maquina que archiva: {platform.node()} · Python {platform.python_version()}",
             f"- Matriz nodo-por-tarea completa (todos los workers con las 3 tareas): "
             f"{'si' if matrix_exit == 0 else 'NO (revisar node-task-matrix.md)'}",
             f"- Nota: {args.note or '(sin nota)'}", "",
             "## Ficheros", "", "| Fichero | Bytes | SHA-256 |", "|---|---|---|"]
    for p in files:
        lines.append(f"| `{p.relative_to(dest).as_posix()}` | {p.stat().st_size} | `{sha256(p)[:16]}...` |")
    lines += ["", "## Como se genero", "",
              "```", f"python scripts/collect_run.py --run-id {args.run_id} --design {args.design}"
              + (f' --note "{args.note}"' if args.note else ""), "```", ""]
    (dest / "RUN.md").write_text("\n".join(lines) + "\n", encoding="utf-8")

    index = Path(args.out) / "INDEX.md"
    if not index.exists():
        index.write_text("# Ejecuciones archivadas\n\n| Run ID | Fecha (UTC) | Diseno | Commit | Hosts | Matriz completa | Nota |\n"
                         "|---|---|---|---|---|---|---|\n", encoding="utf-8")
    rows = [l for l in index.read_text(encoding="utf-8").splitlines()
            if not l.startswith(f"| [{args.run_id}]")]
    rows.append(f"| [{args.run_id}]({args.run_id}/RUN.md) | {now} | {args.design} | "
                f"`{commit[:8] or '-'}` | {len(hosts)} | {'si' if matrix_exit == 0 else 'no'} | {args.note} |")
    index.write_text("\n".join(rows) + "\n", encoding="utf-8")

    print(f"Ejecucion archivada en {dest}")
    print(f"  logs: {len(copied)}  reconciliacion: {len(reconciliation)}  matriz completa: {'si' if matrix_exit == 0 else 'NO'}")
    print(f"  Mapa de ejecuciones: {index}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
