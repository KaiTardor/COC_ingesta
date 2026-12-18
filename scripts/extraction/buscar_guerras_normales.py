
#!/usr/bin/env python3
"""Busca guerras normales cerradas en un mes mediante el warlog."""

import argparse
import json
import sys

from datetime import datetime, timezone
from pathlib import Path
from random import Random
from urllib.error import HTTPError, URLError
from urllib.parse import quote, urlencode
from contextlib import ExitStack

from scripts.common.config import BASE, MONTH_GRACE_DAYS
from scripts.common.calendar import months_to_process

from scripts.common.files import (
    read_json,
    write_json_atomically,
    write_ndjson,
    lock_root,
)

from scripts.common.api import (
    RateLimitExceeded,
    RequestBudgetExceeded,
    fetch_json,
    get_token,
)
from scripts.common.clans import clan_tags


def warlog(tag, token):
    url = (
        f"{BASE}/clans/"
        f"{quote(tag, safe='')}/warlog"
    )

    params = {"limit": 50}
    seen_cursors = set()

    while True:
        page = fetch_json(
            f"{url}?{urlencode(params)}",
            token,
        )

        yield from page["items"]

        after = (
            page.get("paging", {})
            .get("cursors", {})
            .get("after")
        )

        if not after:
            return

        if after in seen_cursors:
            raise ValueError(
                "La API repitió un cursor de paginación"
            )

        seen_cursors.add(after)

        params["after"] = after


def collect_clan_months(tag, months, token):
    records = {month: {} for month in months}

    oldest = newest = None
    status = "ok"
    error_reason = None

    try:
        for war in warlog(tag, token):
            end = war["endTime"]

            end_day = datetime.strptime(
                end[:8],
                "%Y%m%d",
            ).date()

            oldest = (
                end_day
                if oldest is None
                else min(oldest, end_day)
            )

            newest = (
                end_day
                if newest is None
                else max(newest, end_day)
            )

            month = end_day.strftime("%Y-%m")

            opponent_tag = (
                war.get("opponent") or {}
            ).get("tag")

            if (
                month not in records
                or war.get("result") not in {
                    "win", "lose", "tie"
                }
                or war.get("attacksPerMember") != 2
                or not opponent_tag
            ):
                continue

            records[month][(end, opponent_tag)] = {
                "month": month,
                "clan_tag": tag,
                "opponent_tag": opponent_tag,
                "payload": war,
            }

    except RateLimitExceeded as error:
        status = "http_429"
        error_reason = str(error)

    except RequestBudgetExceeded as error:
        status = "budget_exhausted"
        error_reason = str(error)

    except HTTPError as error:
        try:
            error_reason = json.load(error).get("reason")

        except (ValueError, AttributeError):
            error_reason = None

        if (
            error.code == 401
            or error_reason in {
                "accessDenied.invalidIp",
                "accessDenied.invalidToken",
            }
        ):
            raise RuntimeError(
                "Revisa el token y la IP autorizada"
            ) from None

        status = f"http_{error.code}"

    except (
        URLError,
        TimeoutError,
        ValueError,
        KeyError,
    ) as error:

        status = "error"
        error_reason = str(error)

    result = {}

    for month in months:
        wars = list(records[month].values())

        summary = {
            "clan_tag": tag,
            "month": month,
            "status": status,
            "error_reason": error_reason,
            "wars": len(wars),
            "oldest_log_day": (
                oldest.isoformat()
                if oldest else None
            ),
            "newest_log_day": (
                newest.isoformat()
                if newest else None
            ),
            "history_reaches_month_start": (
                oldest is not None
                and oldest.isoformat() <= f"{month}-01"
            ),
        }

        result[month] = wars, summary

    return result


def collect_clan(tag, month, token):
    return collect_clan_months(
        tag,
        [month],
        token,
    )[month]


def print_progress(index, total, summary, cached=False):
    source = " | guardado" if cached else ""

    print(
        f"[{index}/{total}] "
        f"{summary['clan_tag']}: "
        f"{summary['wars']} guerras | "
        f"{summary['status']} | "
        f"histórico desde "
        f"{summary['oldest_log_day'] or '-'}"
        f"{source}",
        flush=True,
    )


def collect_to_root(root, groups, month, tags, token, refresh):
    manifest_path = root / "manifest.json"

    if (
        manifest_path.exists()
        and read_json(manifest_path)["month"] != month
    ):
        raise RuntimeError(
            f"{root} ya contiene una extracción de otro mes"
        )

    clans_dir = root / "clanes"
    attempts_dir = root / "intentos"

    clans_dir.mkdir(exist_ok=True)
    attempts_dir.mkdir(exist_ok=True)

    manifest_tags = set(tags)

    if groups == "tracking" and manifest_path.exists():
        previous_manifest = read_json(manifest_path)

        manifest_tags.update(
            previous_manifest["clan_tags"]
        )

    manifest = {
        "month": month,
        "groups_file": str(groups),
        "clan_tags": sorted(manifest_tags),
    }

    write_json_atomically(
        manifest_path,
        manifest,
    )

    rows = inaccessible = retryable = 0

    reusable = {
        "ok",
        "http_403",
        "http_404",
    }

    for index, tag in enumerate(tags, 1):

        path = clans_dir / f"{tag[1:]}.json"
        attempt_path = (
            attempts_dir / f"{tag[1:]}.json"
        )

        previous = (
            read_json(path)
            if path.exists()
            else None
        )

        last_attempt = (
            read_json(attempt_path)
            if attempt_path.exists()
            else previous
        )

        cached = (
            previous is not None
            and last_attempt is not None
            and not refresh
            and last_attempt["coverage"]["status"]
            in reusable
        )

        if cached:
            summary = last_attempt["coverage"]

        else:
            wars, summary = collect_clan(
                tag,
                month,
                token,
            )

            fetched_at = datetime.now(
                timezone.utc
            ).isoformat()

            snapshot = {
                "coverage": summary,
                "fetched_at_utc": fetched_at,
                "records": wars,
            }

            attempt = {
                "coverage": summary,
                "fetched_at_utc": fetched_at,
            }

            if (
                summary["status"] == "ok"
                or previous is None
                or previous["coverage"]["status"] != "ok"
            ):
                write_json_atomically(
                    path,
                    snapshot,
                )

            else:
                print(
                    f"{tag}: se conserva la descarga "
                    f"anterior ({summary['status']} "
                    "al actualizar)."
                )

            write_json_atomically(
                attempt_path,
                attempt,
            )

        print_progress(
            index,
            len(tags),
            summary,
            cached,
        )

        if summary["status"] == "ok":
            rows += summary["wars"]

        elif summary["status"] in reusable:
            inaccessible += 1

        else:
            retryable += 1

    print(
        f"{rows} filas clan-guerra; "
        f"{inaccessible} clanes inaccesibles; "
        f"{retryable} clanes pendientes de reintento. "
        f"Salida: {root}"
    )

    return int(
        retryable > 0
        or inaccessible == len(tags)
    )


def collect_automatic(root, months, tags, token):
    roots = {
        month: root / month
        for month in months
    }

    inaccessible = retryable = 0

    totals = {
        month: 0
        for month in months
    }

    with ExitStack() as stack:
        for month, directory in sorted(roots.items()):
            stack.enter_context(lock_root(directory))

            (directory / "clanes").mkdir(exist_ok=True)
            (directory / "intentos").mkdir(exist_ok=True)

            manifest_path = directory / "manifest.json"
            manifest_tags = set(tags)

            if manifest_path.exists():
                manifest = read_json(manifest_path)

                if manifest["month"] != month:
                    raise ValueError(
                        f"Temporada incoherente: {directory}"
                    )

                manifest_tags.update(manifest["clan_tags"])

            write_json_atomically(
                manifest_path,
                {
                    "month": month,
                    "groups_file": "tracking",
                    "clan_tags": sorted(manifest_tags),
                },
            )

        for index, tag in enumerate(tags, 1):
            observations = collect_clan_months(
                tag,
                months,
                token,
            )

            fetched_at = datetime.now(
                timezone.utc
            ).isoformat()

            for month, (wars, summary) in observations.items():
                directory = roots[month]

                snapshot_path = (
                    directory / "clanes" / f"{tag[1:]}.json"
                )

                attempt_path = (
                    directory / "intentos" / f"{tag[1:]}.json"
                )

                previous = (
                    read_json(snapshot_path)
                    if snapshot_path.exists()
                    else None
                )

                snapshot = {
                    "coverage": summary,
                    "fetched_at_utc": fetched_at,
                    "records": wars,
                }

                attempt = {
                    "coverage": summary,
                    "fetched_at_utc": fetched_at,
                }

                if (
                    summary["status"] == "ok"
                    or previous is None
                    or previous["coverage"]["status"] != "ok"
                ):
                    write_json_atomically(
                        snapshot_path,
                        snapshot,
                    )

                write_json_atomically(
                    attempt_path,
                    attempt,
                )

                if summary["status"] == "ok":
                    totals[month] += len(wars)

                print(f"Temporada {month} | ", end="")
                print_progress(
                    index,
                    len(tags),
                    summary,
                )

            status = observations[months[0]][1]["status"]

            if status in {"http_403", "http_404"}:
                inaccessible += 1

            elif status != "ok":
                retryable += 1

            if status == "http_429":
                print("Límite API alcanzado; ciclo detenido.")
                break

            if status == "budget_exhausted":
                print("Presupuesto de peticiones agotado; ciclo detenido.")
                break

    for month, count in totals.items():
        print(f"{month}: {count} perspectivas recuperadas")

    print(f"Clanes inaccesibles: {inaccessible}")
    print(f"Clanes con errores temporales: {retryable}")

    return int(
        retryable > 0
        or inaccessible == len(tags)
    )


def main():
    parser = argparse.ArgumentParser(
        description=__doc__
    )

    source = parser.add_mutually_exclusive_group(
        required=True
    )

    source.add_argument(
        "--groups",
        type=Path,
        help="Ruta al groups.ndjson",
    )

    source.add_argument(
        "--tracking",
        action="store_true",
        help="Consultar clanes activos desde Databricks",
    )

    season = parser.add_mutually_exclusive_group()

    season.add_argument(
        "--month",
        default="2026-10",
        help="Mes de cierre UTC (YYYY-MM)",
    )

    season.add_argument(
        "--auto-month",
        action="store_true",
        help="Procesar automáticamente las temporadas UTC",
    )

    parser.add_argument(
        "--max-clans",
        type=int,
        help="0 = todos los clanes disponibles",
    )

    output = parser.add_mutually_exclusive_group(
        required=True
    )

    output.add_argument(
        "--root",
        type=Path,
        help="Directorio de archivos JSON por clan",
    )

    output.add_argument(
        "--out",
        type=Path,
        help="Directorio para los NDJSON del piloto",
    )

    parser.add_argument(
        "--refresh",
        action="store_true",
        help="Volver a consultar los clanes guardados",
    )

    args = parser.parse_args()

    if args.auto_month:
        if not args.tracking or args.root is None:
            parser.error("--auto-month requiere --tracking y --root")

        months = months_to_process(
            grace_days=MONTH_GRACE_DAYS
        )

        args.month = months[-1]

        print("Temporadas seleccionadas:", ", ".join(months))

    try:
        month = datetime.strptime(
            args.month,
            "%Y-%m",
        ).strftime("%Y-%m")

        max_clans = args.max_clans

        if max_clans is None:
            max_clans = (
                0 if args.root is not None else 15
            )

        if max_clans < 0:
            raise ValueError(
                "--max-clans debe ser >= 0"
            )

        if args.tracking:
            from scripts.tracking.gestionar_tracking import (
                pending_clans,
            )

            if args.root is None:
                raise ValueError(
                    "--tracking requiere --root"
                )

            tags = pending_clans(
                "warlog",
                limit=max_clans,
            )

            args.refresh = True

        else:
            tags = clan_tags(
                args.groups,
                month,
            )

            if 0 < max_clans < len(tags):
                tags = sorted(
                    Random(2026).sample(
                        tags,
                        max_clans,
                    )
                )

    except Exception as error:
        parser.error(str(error))

    if not tags:
        if args.tracking:
            print(
                "No hay clanes pendientes de consulta."
            )
            return 0

        parser.error(
            "No se encontraron clanes"
        )

    if args.refresh and args.root is None:
        parser.error(
            "--refresh requiere --root"
        )

    try:
        token = get_token()
    except ValueError as error:
        parser.error(str(error))

    if args.root is not None:
        try:
            if args.auto_month:
                return collect_automatic(
                    args.root,
                    months,
                    tags,
                    token,
                )

            with lock_root(args.root):
                return collect_to_root(
                    args.root,
                    "tracking"
                    if args.tracking
                    else args.groups,
                    month,
                    tags,
                    token,
                    args.refresh,
                )

        except (
            OSError,
            ValueError,
            KeyError,
            RuntimeError,
        ) as error:
            parser.exit(2, f"{error}\n")

        except KeyboardInterrupt:
            parser.exit(
                130,
                "Descarga interrumpida. "
                "Repite el comando para continuar.\n",
            )

    all_wars = []
    coverage = []

    for index, tag in enumerate(tags, 1):
        try:
            wars, summary = collect_clan(
                tag,
                month,
                token,
            )

        except RuntimeError as error:
            parser.exit(2, f"{error}\n")

        all_wars.extend(wars)
        coverage.append(summary)

        print_progress(
            index,
            len(tags),
            summary,
        )

    args.out.mkdir(
        parents=True,
        exist_ok=True,
    )

    write_ndjson(
        args.out / "guerras_normales.ndjson",
        all_wars,
    )

    write_ndjson(
        args.out / "cobertura_clanes.ndjson",
        coverage,
    )

    failures = sum(
        row["status"] != "ok"
        for row in coverage
    )

    print(
        f"{len(all_wars)} filas clan-guerra, "
        f"{failures} clanes con errores. "
        f"Salida: {args.out}"
    )

    return 1 if failures == len(tags) else 0


if __name__ == "__main__":
    sys.exit(main())
