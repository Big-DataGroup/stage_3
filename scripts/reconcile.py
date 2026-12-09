#!/usr/bin/env python3
"""Reconciliacion de integridad del cluster (Diseno A). Solo libreria estandar.

Distingue tres cosas que un simple "esta caido" no separa:
  * indisponibilidad temporal  -> un nodo no responde o va por detras (se recupera)
  * perdida real de datos      -> un documento/segmento reconocido desaparece o cambia
  * trabajo duplicado          -> el mismo documento se ingiere o indexa dos veces

Dos fases:
  1) Tomar una foto del cluster (antes, durante y despues del fallo):
       python scripts/reconcile.py snapshot --label before \
           --coordinator http://localhost:7000 \
           --workers http://localhost:8081,http://localhost:8082 --out evidence
  2) Analizar las fotos en orden cronologico y generar el informe:
       python scripts/reconcile.py report evidence/*.json --out evidence/reconciliation.md

Codigo de salida del informe: 0 = sin perdida ni divergencia ni duplicados;
1 = se encontro alguno; 2 = uso incorrecto.
"""
import argparse
import glob
import json
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

TIMEOUT = 4  # segundos por peticion


# ----------------------------------------------------------------- recogida

def fetch(url):
    """Devuelve (datos, None) o (None, error)."""
    try:
        with urllib.request.urlopen(url, timeout=TIMEOUT) as response:
            return json.loads(response.read().decode("utf-8")), None
    except urllib.error.HTTPError as e:
        # un 503 con cuerpo JSON (readiness) tambien trae informacion util
        try:
            return json.loads(e.read().decode("utf-8")), f"HTTP {e.code}"
        except Exception:
            return None, f"HTTP {e.code}"
    except Exception as e:  # noqa: BLE001 - cualquier fallo de red es "no responde"
        return None, str(e) or e.__class__.__name__


def take_snapshot(args):
    snapshot = {
        "label": args.label,
        "taken_at_ms": int(time.time() * 1000),
        "coordinator": {"url": args.coordinator},
        "workers": [],
    }
    inventory, error = fetch(args.coordinator.rstrip("/") + "/internal/inventory?verify=true")
    snapshot["coordinator"]["reachable"] = inventory is not None and error is None
    snapshot["coordinator"]["inventory"] = inventory if not error else None
    snapshot["coordinator"]["error"] = error
    for url in [w for w in args.workers.split(",") if w.strip()]:
        url = url.strip().rstrip("/")
        status, error = fetch(url + "/internal/index/status")
        ready, _ = fetch(url + "/internal/health/ready")
        snapshot["workers"].append({
            "url": url,
            "reachable": status is not None and error is None,
            "error": error,
            "status": status if not error else None,
            "ready": None if ready is None else ready.get("ready"),
        })
    out = Path(args.out)
    out.mkdir(parents=True, exist_ok=True)
    path = out / f"{snapshot['taken_at_ms']}-{args.label}.json"
    path.write_text(json.dumps(snapshot, indent=2), encoding="utf-8")
    reachable = sum(w["reachable"] for w in snapshot["workers"])
    print(f"{path}  coordinador={'OK' if snapshot['coordinator']['reachable'] else 'NO RESPONDE'}"
          f"  workers={reachable}/{len(snapshot['workers'])}")


# ----------------------------------------------------------------- analisis

class Finding:
    # LOSS, DIVERGENCE y DUPLICATE son problemas; STALE y UNAVAILABLE son temporales.
    PROBLEMS = {"LOSS", "DIVERGENCE", "DUPLICATE"}

    def __init__(self, kind, subject, detail):
        self.kind, self.subject, self.detail = kind, subject, detail

    @property
    def is_problem(self):
        return self.kind in self.PROBLEMS


def books_of(snapshot):
    inventory = snapshot["coordinator"].get("inventory")
    if not inventory:
        return None
    return {int(b["book_id"]): b for b in inventory["books"]}


def check_snapshot(snapshot):
    findings = []
    coordinator = snapshot["coordinator"]
    if not coordinator["reachable"]:
        findings.append(Finding("UNAVAILABLE", "coordinador",
                                f"no responde ({coordinator.get('error')})"))
    books = books_of(snapshot)
    inventory = coordinator.get("inventory") or {}
    manifest = inventory.get("latest_manifest")

    if books is not None:
        for book_id, b in sorted(books.items()):
            name = f"libro {book_id}"
            # 1) los ficheros guardados deben coincidir con el checksum registrado
            for kind, recorded, actual in (
                    ("documento", b.get("document_sha256"), b.get("document_actual_sha256")),
                    ("segmento", b.get("segment_sha256"), b.get("segment_actual_sha256"))):
                if recorded and actual == "missing":
                    findings.append(Finding("LOSS", name, f"{kind} registrado pero el fichero no existe"))
                elif recorded and actual and actual != recorded:
                    findings.append(Finding("LOSS", name, f"{kind} corrupto: checksum {actual[:12]} != {recorded[:12]}"))
            # 2) trabajo duplicado
            if b.get("ingest_commits", 0) > 1:
                findings.append(Finding("DUPLICATE", name,
                                        f"descarga confirmada {b['ingest_commits']} veces"))
            if b.get("index_commits", 0) > b.get("index_requests", 1):
                findings.append(Finding("DUPLICATE", name,
                                        f"indexado confirmado {b['index_commits']} veces para "
                                        f"{b.get('index_requests', 1)} peticion(es)"))
            # 3) publicado => debe estar en el manifiesto con el mismo checksum
            if b.get("state") == "PUBLISHED" and manifest:
                entry = manifest["documents"].get(str(book_id))
                if entry is None:
                    findings.append(Finding("LOSS", name, "figura PUBLISHED pero no esta en la ultima version del indice"))
                elif entry["document_sha256"] != b.get("document_sha256"):
                    findings.append(Finding("DIVERGENCE", name, "el indice publicado usa otro checksum de documento"))

    # 4) cada worker frente a la ultima version publicada
    for w in snapshot["workers"]:
        name = w["url"]
        if not w["reachable"]:
            findings.append(Finding("UNAVAILABLE", name, f"no responde ({w.get('error')})"))
            continue
        status = w["status"]
        design = status.get("design", "A")
        version, sha = status.get("version", 0), status.get("snapshot_sha256")
        if not manifest:
            continue
        if version < manifest["version"]:
            findings.append(Finding("STALE", name,
                                    f"sirve la version {version}; la ultima publicada es {manifest['version']}"))
        elif version == manifest["version"]:
            if design == "A" and sha != manifest["snapshot_sha256"]:
                findings.append(Finding("DIVERGENCE", name,
                                        f"version {version} con checksum distinto del publicado"))
            docs = {str(k): v for k, v in (status.get("documents") or {}).items()}
            expected = {k: v["document_sha256"] for k, v in manifest["documents"].items()}
            for k in sorted(set(expected) - set(docs), key=int):
                findings.append(Finding("LOSS", name, f"le falta el libro {k} de la version {version}"))
            for k in sorted(set(docs) - set(expected), key=int):
                findings.append(Finding("DIVERGENCE", name, f"contiene el libro {k}, que no esta en la version {version}"))
            for k in sorted(set(docs) & set(expected), key=int):
                if design == "B":
                    if docs[k] != "indexed":
                        findings.append(Finding("DIVERGENCE", name, f"libro {k} en estado inesperado: {docs[k]}"))
                elif docs[k] != expected[k]:
                    findings.append(Finding("DIVERGENCE", name, f"libro {k} con checksum distinto"))
        else:
            findings.append(Finding("DIVERGENCE", name,
                                    f"version {version} mayor que la publicada ({manifest['version']})"))
    return findings


def check_transitions(snapshots):
    """Compara fotos consecutivas: nada reconocido puede desaparecer ni cambiar."""
    findings = []
    seen = {}            # libro -> (checksum de documento, foto donde se vio)
    best_version = 0
    for snap in snapshots:
        books = books_of(snap)
        if books is not None:
            for book_id, b in books.items():
                sha = b.get("document_sha256")
                if sha:
                    seen.setdefault(book_id, (sha, snap["label"]))
            for book_id, (sha, label) in seen.items():
                current = books.get(book_id)
                if current is None:
                    findings.append(Finding("LOSS", f"libro {book_id}",
                                            f"estaba en '{label}' y ya no esta en '{snap['label']}'"))
                elif current.get("document_sha256") and current["document_sha256"] != sha:
                    findings.append(Finding("DIVERGENCE", f"libro {book_id}",
                                            f"su checksum cambio entre '{label}' y '{snap['label']}'"))
            manifest = (snap["coordinator"]["inventory"] or {}).get("latest_manifest")
            if manifest:
                if manifest["version"] < best_version:
                    findings.append(Finding("LOSS", "indice",
                                            f"la ultima version retrocedio de {best_version} a {manifest['version']}"))
                best_version = max(best_version, manifest["version"])
    return findings


def build_report(paths, snapshots):
    lines = ["# Informe de reconciliacion", "",
             f"Fotos analizadas: {len(snapshots)}", ""]
    all_findings = []
    timeline = []
    unavailable_before = set()
    for snap in snapshots:
        findings = check_snapshot(snap)
        timeline.append((snap, findings))
        all_findings += findings

    transitions = check_transitions(snapshots)
    all_findings += transitions

    lines += ["## Resumen por foto", "",
              "| Foto | Hora (UTC) | Coord. | Workers | Version | Libros | Temporales | Problemas |",
              "|---|---|---|---|---|---|---|---|"]
    for snap, findings in timeline:
        inventory = snap["coordinator"].get("inventory") or {}
        manifest = inventory.get("latest_manifest")
        books = books_of(snap)
        up = sum(w["reachable"] for w in snap["workers"])
        hour = time.strftime("%H:%M:%S", time.gmtime(snap["taken_at_ms"] / 1000))
        lines.append("| {} | {} | {} | {}/{} | {} | {} | {} | {} |".format(
            snap["label"], hour, "OK" if snap["coordinator"]["reachable"] else "CAIDO",
            up, len(snap["workers"]), manifest["version"] if manifest else "-",
            len(books) if books is not None else "-",
            sum(1 for f in findings if not f.is_problem),
            sum(1 for f in findings if f.is_problem)))
    lines.append("")

    lines += ["## Detalle", ""]
    for snap, findings in timeline:
        lines.append(f"### {snap['label']}")
        if not findings:
            lines.append("Sin hallazgos.")
        for f in findings:
            lines.append(f"- **{f.kind}** · {f.subject}: {f.detail}")
        lines.append("")
    if transitions:
        lines += ["### Entre fotos", ""]
        lines += [f"- **{f.kind}** · {f.subject}: {f.detail}" for f in transitions]
        lines.append("")

    # Veredicto: lo temporal solo cuenta como tal si una foto posterior lo ve resuelto.
    last = timeline[-1][1] if timeline else []
    lasting = [f for f in last if f.kind in ("UNAVAILABLE", "STALE")]
    temporary = {(f.kind, f.subject) for _, fs in timeline[:-1] for f in fs
                 if f.kind in ("UNAVAILABLE", "STALE")}
    still = {(f.kind, f.subject) for f in lasting}
    recovered = sorted(temporary - still)
    problems = [f for f in all_findings if f.is_problem]

    lines += ["## Veredicto", ""]
    lines.append(f"- Perdida de datos: **{'SI' if any(f.kind == 'LOSS' for f in problems) else 'no observada'}**")
    lines.append(f"- Divergencia de indice o checksums: **{'SI' if any(f.kind == 'DIVERGENCE' for f in problems) else 'no observada'}**")
    lines.append(f"- Trabajo duplicado: **{'SI' if any(f.kind == 'DUPLICATE' for f in problems) else 'no observado'}**")
    lines.append("- Indisponibilidad temporal ya resuelta en la ultima foto: "
                 + (", ".join(f"{k.lower()} de {s}" for k, s in recovered) if recovered else "ninguna"))
    if lasting:
        lines.append("- **Sigue sin resolverse en la ultima foto**: "
                     + ", ".join(f"{f.kind.lower()} de {f.subject}" for f in lasting))
    lines.append("")
    lines.append("Nota: 'no observada' solo cubre lo medido en estas fotos; no demuestra ausencia de perdida en general.")
    return "\n".join(lines) + "\n", problems


def run_report(args):
    # PowerShell no expande comodines: lo hacemos aqui (tambien vale en Linux/macOS).
    paths = []
    for pattern in args.snapshots:
        matches = glob.glob(pattern)
        paths += [Path(m) for m in (matches if matches else [pattern])]
    paths = sorted(set(paths))
    if not paths:
        print("Indica al menos una foto", file=sys.stderr)
        return 2
    missing = [str(p) for p in paths if not p.is_file()]
    if missing:
        print("No existe: " + ", ".join(missing), file=sys.stderr)
        return 2
    snapshots = sorted((json.loads(p.read_text(encoding="utf-8")) for p in paths),
                       key=lambda s: s["taken_at_ms"])
    text, problems = build_report(paths, snapshots)
    if args.out:
        Path(args.out).write_text(text, encoding="utf-8")
        print(f"Informe escrito en {args.out}")
    print(text)
    return 1 if problems else 0


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = parser.add_subparsers(dest="command", required=True)
    snap = sub.add_parser("snapshot", help="toma una foto del cluster")
    snap.add_argument("--label", required=True, help="before, during, after... (sin espacios)")
    snap.add_argument("--coordinator", required=True)
    snap.add_argument("--workers", required=True, help="URLs separadas por comas")
    snap.add_argument("--out", default="evidence")
    rep = sub.add_parser("report", help="analiza fotos y genera el informe")
    rep.add_argument("snapshots", nargs="+")
    rep.add_argument("--out")
    args = parser.parse_args()
    if args.command == "snapshot":
        take_snapshot(args)
        return 0
    return run_report(args)


if __name__ == "__main__":
    sys.exit(main())
