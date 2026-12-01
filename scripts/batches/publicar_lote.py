"""Creación y publicación de lotes de ingesta."""

import re

from contextlib import contextmanager
from tempfile import TemporaryDirectory
from pathlib import Path

from scripts.batches.gestion_lotes import (
    next_batch,
    reserved_batches,
)

from scripts.batches.ingestar_lote import inventory

from scripts.common.config import EXPORT_ROOT

from scripts.common.files import write_json_atomically


@contextmanager
def publish_batch(
    export_root,
    month,
    kind,
    batch=None,
    run_id=None,
):
    export_root = Path(export_root)

    if not re.fullmatch(
        r"\d{4}-(0[1-9]|1[0-2])",
        month,
    ):
        raise ValueError("Temporada no válida")

    if run_id is not None:

        if export_root.resolve() != EXPORT_ROOT.resolve():
            raise ValueError(
                "Los ciclos utilizan el directorio "
                "de exportación principal"
            )

        from scripts.orchestration.run_context import (
            load_context,
            reserve_batch,
        )

        context = load_context(run_id)

        from scripts.orchestration.pipeline_state import (
            PIPELINES,
        )

        expected_kind, _ = PIPELINES[
            context["pipeline"]
        ]

        if kind != expected_kind:
            raise ValueError(
                "Tipo de lote incompatible con el ciclo"
            )

        if month not in context["seasons"]:
            raise ValueError("Temporada ajena al ciclo")

        pending = [
            key.split("/")[1]
            for key in context["reserved_batches"]
            if key.startswith(f"{month}/")
            and not (export_root / key).exists()
        ]

        if len(pending) > 1:
            raise RuntimeError(
                "Existe más de una reserva pendiente"
            )

        if pending:
            if batch is not None and batch != pending[0]:
                raise ValueError(
                    "El ciclo tiene otro lote reservado"
                )

            batch = pending[0]

        elif batch is None:
            batch = next_batch(export_root, month)

    elif batch is None:
        batch = next_batch(export_root, month)

    if not re.fullmatch(r"lote_\d+", batch):
        raise ValueError("Identificador de lote no válido")

    owner = reserved_batches(
        export_root,
        month,
    ).get(batch)

    if owner is not None and owner != run_id:
        raise RuntimeError(
            f"Lote reservado por otro ciclo: "
            f"{month}/{batch}"
        )

    season_path = export_root / month
    season_path.mkdir(
        parents=True,
        exist_ok=True,
    )

    destination = season_path / batch

    if destination.exists():
        raise FileExistsError(destination)

    if run_id is not None:
        reserve_batch(
            run_id,
            month,
            batch,
        )

    with TemporaryDirectory(
        prefix=".pending_",
        dir=season_path,
    ) as directory:

        temporary = Path(directory) / batch
        temporary.mkdir()

        yield temporary, destination

        manifest = inventory(
            temporary,
            month,
            batch,
            kind,
        )

        write_json_atomically(
            temporary / "manifest_ingesta.json",
            manifest,
        )

        if destination.exists():
            raise FileExistsError(destination)

        from scripts.common.remote_snapshots import (
            enabled,
            persist_batch,
        )

        if enabled():
            if run_id is None:
                raise RuntimeError(
                    "La publicación remota requiere un ciclo"
                )

            persist_batch(
                run_id,
                month,
                batch,
                temporary,
            )

        temporary.rename(destination)
