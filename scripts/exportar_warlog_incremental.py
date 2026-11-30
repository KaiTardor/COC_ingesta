
#!/usr/bin/env python3
"""Exporta incrementalmente guerras normales y cobertura."""

import argparse
import hashlib
import json
import shutil
import tempfile

from datetime import datetime
from pathlib import Path

from scripts.buscar_guerras_normales import (
    lock_root,
    read_json,
)

from scripts.exportar_guerras_normales import (
    fila_exportada,
    normalizar_tag,
)

from scripts.gestion_lotes import next_batch

from scripts.ingestar_lote import (
    inventory,
    single_runner,
)


WAR_FILE = "guerras_normales.ndjson"
COVERAGE_FILE = "normal_war_coverage.ndjson"


def content_hash(row):
    content = {
        key: value
        for key, value in row.items()
        if key not in {
            "source_path",
            "fetched_at_utc",
        }
    }

    encoded = json.dumps(
        content,
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
    ).encode("utf-8")

    return hashlib.sha256(encoded).hexdigest()


def parse_timestamp(value):
    timestamp = datetime.fromisoformat(value)

    if timestamp.tzinfo is None:
        raise ValueError(
            "Fecha de extracción sin zona horaria"
        )

    return timestamp


def read_ndjson(path):
    with path.open(encoding="utf-8") as stream:
        for line in stream:
            if line.strip():
                yield json.loads(line)


def war_key(row):
    return (
        row["war_id"],
        row["clan_tag"],
    )


def coverage_key(row):
    return (
        row["season"],
        row["clan_tag"],
        parse_timestamp(row["fetched_at_utc"]),
    )


def read_exported_batches(export_root, month):
    wars = {}
    coverage = set()

    season_path = export_root / month

    folders = sorted(
        (
            folder
            for folder in season_path.glob("lote_*")
            if folder.is_dir()
            and folder.name[5:].isdigit()
        ),
        key=lambda folder: int(folder.name[5:]),
    )

    for folder in folders:
        manifest_path = folder / "manifest_ingesta.json"

        if not manifest_path.is_file():
            if (
                (folder / WAR_FILE).exists()
                or (folder / COVERAGE_FILE).exists()
            ):
                raise ValueError(
                    f"Lote pendiente de cerrar: {folder}"
                )

            continue

        manifest = read_json(manifest_path)

        if manifest["kind"] != "normales":
            continue

        expected = inventory(
            folder,
            month,
            folder.name,
            "normales",
        )

        if manifest != expected:
            raise ValueError(
                f"Lote cerrado modificado: {folder}"
            )

        for row in read_ndjson(folder / WAR_FILE):
            key = war_key(row)

            fetched_at = row.get("fetched_at_utc")

            rank = (
                parse_timestamp(fetched_at).timestamp()
                if fetched_at
                else float("-inf"),
                int(folder.name[5:]),
            )

            previous = wars.get(key)

            if previous is None or rank >= previous[0]:
                wars[key] = (
                    rank,
                    content_hash(row),
                )

        for row in read_ndjson(folder / COVERAGE_FILE):
            coverage.add(coverage_key(row))

    return wars, coverage


def read_captures(root, month):
    manifest = read_json(root / "manifest.json")

    if manifest["month"] != month:
        raise ValueError("Temporada incorrecta")

    tags = [
        normalizar_tag(tag)
        for tag in manifest["clan_tags"]
    ]

    if not tags or len(tags) != len(set(tags)):
        raise ValueError(
            "Lista de clanes vacía o duplicada"
        )

    wars = {}
    coverage = []

    for tag in sorted(tags):
        path = root / "clanes" / f"{tag[1:]}.json"

        if not path.is_file():
            raise ValueError(
                f"Captura pendiente: {tag}"
            )

        capture = read_json(path)

        summary = capture["coverage"]
        records = capture["records"]

        fetched_at = capture["fetched_at_utc"]

        parse_timestamp(fetched_at)

        if (
            summary["month"] != month
            or summary["clan_tag"] != tag
            or summary["wars"] != len(records)
        ):
            raise ValueError(
                f"Captura incoherente: {path}"
            )

        attempt_path = root / "intentos" / f"{tag[1:]}.json"

        attempt = (
            read_json(attempt_path)
            if attempt_path.is_file()
            else capture
        )

        attempt_summary = attempt["coverage"]

        if (
            attempt_summary["month"] != month
            or attempt_summary["clan_tag"] != tag
        ):
            raise ValueError(
                f"Intento de consulta incoherente: {attempt_path}"
            )

        parse_timestamp(attempt["fetched_at_utc"])

        coverage.append({
            "season": month,
            "clan_tag": tag,
            "fetched_at_utc": attempt["fetched_at_utc"],
            "payload": attempt_summary,
        })

        if summary["status"] != "ok":
            continue

        origin = (
            Path(root.name)
            / path.relative_to(root)
        ).as_posix()

        for record in records:
            row = fila_exportada(
                record,
                tag,
                month,
                origin,
            )

            row["fetched_at_utc"] = fetched_at

            key = war_key(row)

            if key in wars:
                raise ValueError(
                    f"Perspectiva duplicada: {key}"
                )

            wars[key] = row

    return wars, coverage


def select_pending_wars(current, exported):
    pending = []

    stats = {
        "new": 0,
        "modified": 0,
        "unchanged": 0,
        "older": 0,
    }

    for key, row in sorted(current.items()):
        fingerprint = content_hash(row)
        previous = exported.get(key)

        if previous is None:
            pending.append(row)
            stats["new"] += 1
            continue

        previous_rank, previous_hash = previous

        if fingerprint == previous_hash:
            stats["unchanged"] += 1
            continue

        captured_at = parse_timestamp(
            row["fetched_at_utc"]
        ).timestamp()

        if captured_at <= previous_rank[0]:
            stats["older"] += 1
            continue

        pending.append(row)
        stats["modified"] += 1

    return pending, stats


def select_pending_coverage(current, exported):
    pending = []

    for row in current:
        key = coverage_key(row)

        if key not in exported:
            pending.append(row)

    return pending


def write_ndjson(path, rows):
    with path.open("w", encoding="utf-8") as stream:
        for row in rows:
            stream.write(
                json.dumps(
                    row,
                    ensure_ascii=False,
                    separators=(",", ":"),
                ) + "\n"
            )


def exportar(root, month, export_root):
    previous_wars, previous_coverage = (
        read_exported_batches(export_root, month)
    )

    current_wars, current_coverage = (
        read_captures(root, month)
    )

    wars, stats = select_pending_wars(
        current_wars,
        previous_wars,
    )

    coverage = select_pending_coverage(
        current_coverage,
        previous_coverage,
    )

    print(f"Temporada: {month}")
    print(f"Perspectivas disponibles: {len(current_wars)}")
    print(f"Perspectivas nuevas: {stats['new']}")
    print(f"Perspectivas modificadas: {stats['modified']}")
    print(f"Perspectivas sin cambios: {stats['unchanged']}")
    print(f"Capturas antiguas ignoradas: {stats['older']}")
    print(f"Nuevas observaciones de cobertura: {len(coverage)}")

    if not wars and not coverage:
        print("Sin cambios. No se genera ningún lote.")
        return None

    batch = next_batch(export_root, month)

    season_path = export_root / month
    season_path.mkdir(parents=True, exist_ok=True)

    destination = season_path / batch

    temporary = Path(
        tempfile.mkdtemp(
            prefix=".pending_",
            dir=season_path,
        )
    )

    try:
        write_ndjson(
            temporary / WAR_FILE,
            wars,
        )

        write_ndjson(
            temporary / COVERAGE_FILE,
            coverage,
        )

        manifest = inventory(
            temporary,
            month,
            batch,
            "normales",
        )

        (temporary / "manifest_ingesta.json").write_text(
            json.dumps(manifest, indent=2),
            encoding="utf-8",
        )

        if destination.exists():
            raise FileExistsError(destination)

        temporary.rename(destination)

    finally:
        if temporary.exists():
            shutil.rmtree(temporary)

    print(f"Lote generado y cerrado: {destination}")

    return destination


def main():
    parser = argparse.ArgumentParser(
        description=__doc__
    )

    parser.add_argument(
        "--root",
        type=Path,
        required=True,
    )

    parser.add_argument(
        "--month",
        required=True,
    )

    parser.add_argument(
        "--export-root",
        type=Path,
        default=Path("export"),
    )

    args = parser.parse_args()

    try:
        month = datetime.strptime(
            args.month,
            "%Y-%m",
        ).strftime("%Y-%m")

        with single_runner():
            with lock_root(args.root):
                exportar(
                    args.root,
                    month,
                    args.export_root,
                )

    except (
        OSError,
        ValueError,
        KeyError,
        TypeError,
        RuntimeError,
    ) as error:
        parser.exit(
            1,
            f"Exportación detenida: {error}\n",
        )


if __name__ == "__main__":
    main()
