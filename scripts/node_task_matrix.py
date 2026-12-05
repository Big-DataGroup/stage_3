#!/usr/bin/env python3
"""Matriz nodo-por-tarea a partir de los logs de evidencia. Solo libreria estandar.

Para cada worker muestra si ha ejecutado ingesta, indexacion y busqueda con
exito, con el ID de tarea / peticion de un ejemplo, y separa lo que el enunciado
pide que no se mezcle: host fisico, identidad del worker, replicas de proceso
(pids) e hilos internos. El coordinador se lista aparte: es infraestructura de
soporte, no un worker de aplicacion.

Fuentes (se pueden combinar):
  --logs  data/*/logs/events.jsonl        ficheros locales (admite comodines)
  --nodes http://h1:8081,http://h2:8081   se descarga /internal/events por red
  --coordinator http://h0:7000            para cruzar quien asigno cada tarea

Ejemplo:
  python scripts/node_task_matrix.py --logs "data/*/logs/events.jsonl" \
      --out evidence/node-task-matrix

Salida: <out>.md y <out>.csv. Codigo de salida 0 si todos los workers tienen
las tres tareas ejecutadas; 1 si falta alguna celda o hay incoherencias.
"""
import argparse
import csv
import glob
import json
import sys
import urllib.request
from collections import defaultdict
from pathlib import Path

TASKS = ("INGEST", "INDEX", "SEARCH")


def parse_lines(text, source):
    events = []
    for line in text.splitlines():
        line = line.strip()
        if not line.startswith("{"):
            continue  # lineas de Jetty/Javalin copiadas de la consola
        try:
            event = json.loads(line)
        except json.JSONDecodeError:
            continue  # linea cortada por un proceso matado a mitad de escritura
        if isinstance(event, dict) and "event" in event:
            event["_source"] = source
            events.append(event)
    return events


def load_files(patterns):
    events = []
    for pattern in patterns:
        paths = glob.glob(pattern) or [pattern]
        for path in paths:
            p = Path(path)
            if not p.is_file():
                print(f"AVISO: no existe {path}", file=sys.stderr)
                continue
            events += parse_lines(p.read_text(encoding="utf-8", errors="replace"), str(p))
    return events


def load_nodes(urls):
    events = []
    for url in urls:
        url = url.strip().rstrip("/")
        if not url:
            continue
        try:
            with urllib.request.urlopen(url + "/internal/events", timeout=10) as r:
                events += parse_lines(r.read().decode("utf-8", errors="replace"), url)
        except Exception as e:  # noqa: BLE001
            print(f"AVISO: no se pudo leer {url}: {e}", file=sys.stderr)
    return events


def dedupe(events):
    """Un mismo log puede llegar por fichero y por red: no contar dos veces."""
    seen, unique = set(), []
    for e in events:
        key = (e.get("ts_ms"), e.get("worker_id"), e.get("pid"), e.get("event"),
               e.get("task_id"), e.get("request_id"), e.get("thread"))
        if key not in seen:
            seen.add(key)
            unique.append(e)
    return unique


def keep_last_run(events):
    """Un log acumula todos los reinicios; aqui se queda con el ultimo proceso de cada worker."""
    latest = {}   # worker_id -> (ts_ms, pid) del ultimo arranque
    for e in events:
        if e["event"] in ("worker_started", "coordinator_started") and e.get("pid") is not None:
            current = latest.get(e.get("worker_id"))
            if current is None or (e.get("ts_ms") or 0) >= current[0]:
                latest[e.get("worker_id")] = (e.get("ts_ms") or 0, e["pid"])
    return [e for e in events
            if e.get("worker_id") not in latest or e.get("pid") == latest[e["worker_id"]][1]]


def parse_since(text):
    from datetime import datetime, timezone
    if text.isdigit():
        return int(text)
    return int(datetime.fromisoformat(text.replace("Z", "+00:00"))
               .replace(tzinfo=timezone.utc if "+" not in text and "Z" not in text else None)
               .timestamp() * 1000)


def build(events):
    workers = {}      # (hostname, worker_id) -> info
    assigned = {}     # task_id -> quien lo asigno el coordinador
    coordinators = {}
    # Primero todas las asignaciones, para no depender del orden de lectura de los logs.
    trace = defaultdict(list)    # task_id o request_id -> eventos
    roles = defaultdict(list)    # (host, worker) -> eventos de arranque / cambio de roles
    for e in events:
        if e["event"] == "task_assigned" and e.get("task_id"):
            assigned[e["task_id"]] = (e.get("assigned_to"), e.get("assigned_host"))
        ident = e.get("task_id") or e.get("request_id")
        if ident:
            trace[ident].append(e)
        if e["event"] in ("worker_started", "roles_applied"):
            roles[(e.get("hostname"), e.get("worker_id"))].append(e)
    for e in events:
        key = (e.get("hostname"), e.get("worker_id"))
        name = e["event"]
        if name == "coordinator_started" or "-coordinator-" in str(e.get("worker_id")):
            coordinators.setdefault(key, {"assigned": 0, "events": 0})["events"] += 1
            if name == "task_assigned":
                coordinators[key]["assigned"] += 1
            continue
        info = workers.setdefault(key, {
            "pids": set(), "threads": set(),
            "cells": {t: {"ok": 0, "first": None, "failed": 0} for t in TASKS}})
        if e.get("pid") is not None:
            info["pids"].add(e["pid"])
        task = None
        if name == "task_completed":
            task = e.get("type")
            ident = e.get("task_id")
            info["threads"].add(e.get("thread"))
        elif name == "search_request" and e.get("status") == 200:
            task, ident = "SEARCH", e.get("request_id")
            info["threads"].add(e.get("thread"))
        elif name == "task_failed" and e.get("type") in TASKS:
            info["cells"][e["type"]]["failed"] += 1
            continue
        if task in TASKS:
            cell = info["cells"][task]
            cell["ok"] += 1
            if cell["first"] is None:
                cell["first"] = {"id": ident, "ts": e.get("ts"), "book_id": e.get("book_id"),
                                 "query": e.get("query"), "index_version": e.get("index_version"),
                                 "thread": e.get("thread"), "pid": e.get("pid")}
            if task != "SEARCH" and ident in assigned and assigned[ident][0] != key[1]:
                info.setdefault("mismatch", []).append(
                    f"{ident}: asignada a {assigned[ident][0]}, completada por {key[1]}")
    return workers, coordinators, trace, roles


def role_names(event):
    return ", ".join(event.get("roles") or []) or "(ninguno)"


def roles_at(roles, ts_ms):
    """Roles activos de cada worker en un instante: ultimo evento de roles anterior a ts_ms."""
    state = {}
    for key, events in roles.items():
        before = [e for e in events if (e.get("ts_ms") or 0) <= ts_ms]
        if before:
            state[key[1]] = role_names(max(before, key=lambda e: e.get("ts_ms") or 0))
    return state


def trace_section(workers, trace, roles):
    """Enlaza cada celda con sus pruebas: asignacion, reclamo, finalizacion y roles."""
    lines = ["## Trazabilidad de cada ejemplo", "",
             "Para cada celda: la cadena de eventos del ID de ejemplo y los roles que tenia cada "
             "worker en el momento de la asignacion (prueba de por que le toco a ese nodo).", ""]
    for (host, worker), info in sorted(workers.items(), key=lambda kv: str(kv[0])):
        for t in TASKS:
            f = info["cells"][t]["first"]
            if not f:
                continue
            events = sorted(trace.get(f["id"], []), key=lambda e: e.get("ts_ms") or 0)
            lines += [f"### {worker} · {t} · `{f['id']}`", "",
                      "| Hora (UTC) | Evento | Quien | Detalle |", "|---|---|---|---|"]
            for e in events:
                detail = []
                for k in ("assigned_to", "attempt", "duration_ms", "status", "query",
                          "index_version", "total", "duration_us", "error"):
                    if e.get(k) is not None:
                        detail.append(f"{k}={e[k]}")
                lines.append(f"| {e.get('ts')} | {e['event']} | {e.get('worker_id')} | {', '.join(detail)} |")
            assign = next((e for e in events if e["event"] == "task_assigned"), None)
            if assign and roles:
                state = roles_at(roles, assign.get("ts_ms") or 0)
                lines += ["", "Roles activos en el instante de la asignacion: "
                          + "; ".join(f"`{w}` = {r}" for w, r in sorted(state.items()))]
            lines.append("")
    if roles:
        lines += ["## Cambios de roles (sin recompilar)", "",
                  "| Hora (UTC) | Worker | Evento | Roles |", "|---|---|---|---|"]
        rows = sorted((e for evs in roles.values() for e in evs), key=lambda e: e.get("ts_ms") or 0)
        for e in rows:
            lines.append(f"| {e.get('ts')} | {e.get('worker_id')} | {e['event']} | {role_names(e)} |")
        lines.append("")
    return lines


def render(workers, coordinators, trace=None, roles=None):
    hosts = {h for h, _ in workers}
    lines = ["# Matriz nodo-por-tarea", ""]
    lines += ["| Host fisico | Worker | Procesos (pids) | Hilos con trabajo | Ingesta | Indexacion | Busqueda |",
              "|---|---|---|---|---|---|---|"]
    missing, csv_rows, issues = [], [], []
    for (host, worker), info in sorted(workers.items(), key=lambda kv: (str(kv[0][0]), str(kv[0][1]))):
        cells = []
        row = {"host": host, "worker_id": worker, "process_replicas": len(info["pids"]),
               "pids": " ".join(map(str, sorted(info["pids"]))), "threads": len(info["threads"])}
        for t in TASKS:
            c = info["cells"][t]
            if c["ok"]:
                f = c["first"]
                detail = f"`{f['id']}`"
                cells.append(f"OK x{c['ok']} · {detail}")
            else:
                cells.append("**FALTA**" + (f" ({c['failed']} fallos)" if c["failed"] else ""))
                missing.append((host, worker, t))
            row[t.lower() + "_ok"] = c["ok"]
            row[t.lower() + "_example"] = c["first"]["id"] if c["first"] else ""
        lines.append(f"| {host} | {worker} | {len(info['pids'])} | {len(info['threads'])} | "
                     + " | ".join(cells) + " |")
        csv_rows.append(row)
        for m in info.get("mismatch", []):
            issues.append(f"{worker}: {m}")
    lines.append("")

    lines += ["## Resumen", "",
              f"- Workers con evidencia: **{len(workers)}**; hosts fisicos distintos: **{len(hosts)}**."]
    if len(hosts) < 2:
        lines.append("- **AVISO:** hay un solo host fisico. Con un solo ordenador esto solo "
                     "demuestra escalado de procesos, no despliegue en maquinas distintas.")
    if missing:
        lines.append("- **Celdas sin evidencia:** " + ", ".join(
            f"{w} ({h}) sin {t}" for h, w, t in missing))
    else:
        lines.append("- Todos los workers tienen ingesta, indexacion y busqueda ejecutadas con exito.")
    for issue in issues:
        lines.append(f"- **INCOHERENCIA** {issue}")
    lines.append("")

    lines += ["## Ejemplos enlazables (primera ejecucion de cada celda)", "",
              "| Worker | Tarea | ID | Detalle | Hora (UTC) |", "|---|---|---|---|---|"]
    for (host, worker), info in sorted(workers.items(), key=lambda kv: str(kv[0])):
        for t in TASKS:
            f = info["cells"][t]["first"]
            if not f:
                continue
            if t == "SEARCH":
                detail = f"q=`{f['query']}` version={f['index_version']}"
            else:
                detail = f"libro {f['book_id']}"
            lines.append(f"| {worker} | {t} | `{f['id']}` | {detail}, hilo {f['thread']}, pid {f['pid']} | {f['ts']} |")
    lines.append("")

    lines += trace_section(workers, trace or {}, roles or {})

    if coordinators:
        lines += ["## Infraestructura de soporte (no son workers de aplicacion)", ""]
        for (host, name), c in sorted(coordinators.items(), key=lambda kv: str(kv[0])):
            lines.append(f"- Coordinador `{name}` en {host}: {c['assigned']} asignaciones de tareas registradas.")
        lines.append("")
    return "\n".join(lines) + "\n", csv_rows, missing, issues


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--logs", nargs="*", default=[], help="ficheros events.jsonl (admite comodines)")
    parser.add_argument("--nodes", default="", help="URLs de workers, separadas por comas")
    parser.add_argument("--coordinator", default="", help="URL del coordinador")
    parser.add_argument("--out", default="", help="prefijo de salida (.md y .csv)")
    parser.add_argument("--last-run", action="store_true",
                        help="solo la ultima ejecucion (proceso) de cada worker; ignora reinicios anteriores")
    parser.add_argument("--since", default="",
                        help="solo eventos desde esta hora UTC (ej. 2026-12-05T16:50:00Z) o en milisegundos")
    args = parser.parse_args()

    events = load_files(args.logs)
    events += load_nodes(args.nodes.split(",") + ([args.coordinator] if args.coordinator else []))
    events = dedupe(events)
    if args.last_run:
        events = keep_last_run(events)
    if args.since:
        since_ms = parse_since(args.since)
        events = [e for e in events if (e.get("ts_ms") or 0) >= since_ms]
    if not events:
        print("No se encontraron eventos. Indica --logs y/o --nodes.", file=sys.stderr)
        return 2

    workers, coordinators, trace, roles = build(events)
    if not workers:
        print("Hay eventos, pero ninguno de un worker de aplicacion.", file=sys.stderr)
        return 2
    text, rows, missing, issues = render(workers, coordinators, trace, roles)
    print(text)
    if args.out:
        Path(args.out).parent.mkdir(parents=True, exist_ok=True)
        Path(args.out + ".md").write_text(text, encoding="utf-8")
        with open(args.out + ".csv", "w", newline="", encoding="utf-8") as f:
            writer = csv.DictWriter(f, fieldnames=list(rows[0].keys()))
            writer.writeheader()
            writer.writerows(rows)
        print(f"Escrito: {args.out}.md y {args.out}.csv")
    return 1 if (missing or issues) else 0


if __name__ == "__main__":
    sys.exit(main())
