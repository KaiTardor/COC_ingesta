"""Creación y publicación de lotes de ingesta."""

import re

from contextlib import contextmanager
from tempfile import TemporaryDirectory

from scripts.batches.gestion_lotes import next_batch
from scripts.batches.ingestar_lote import inventory
from scripts.common.files import write_json_atomically


@contextmanager
def publish_batch(export_root, month, kind, batch=None):
    if not re.fullmatch(
        r"\d{4}-(0[1-9]|1[0-2])",
        month,
    ):
        raise ValueError("Temporada no válida")

    if batch is None:
        batch = next_batch(export_root, month)

    if not re.fullmatch(r"lote_\d+", batch):
        raise ValueError("Identificador de lote no válido")

    season_path = export_root / month

    season_path.mkdir(
        parents=True,
        exist_ok=True,
    )

    destination = season_path / batch

    if destination.exists():
        raise FileExistsError(destination)

    with TemporaryDirectory(
        prefix=".pending_",
        dir=season_path,
    ) as directory:

        from pathlib import Path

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

        temporary.rename(destination)
