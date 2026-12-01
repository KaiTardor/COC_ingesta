"""Snapshots recuperables de capturas y lotes."""

import io
import shutil
import zipfile

from pathlib import Path, PurePosixPath
from tempfile import TemporaryDirectory

from databricks.sdk.errors import NotFound

from scripts.common.config import EXPORT_ROOT
from scripts.common.remote_storage import (
    CAPTURES_ROOT,
    CONTEXTS_ROOT,
    enabled,
    download_bytes,
    upload_bytes,
)


def persist_tree(root, destination):

    root = Path(root)

    if not root.is_dir():
        raise FileNotFoundError(root)

    buffer = io.BytesIO()

    with zipfile.ZipFile(
        buffer,
        mode="w",
        compression=zipfile.ZIP_DEFLATED,
    ) as archive:

        for path in sorted(root.rglob("*")):

            if path.is_symlink():
                raise ValueError(f"Enlace no admitido: {path}")

            if not path.is_file():
                continue

            if path.name.endswith(".lock"):
                continue

            archive.write(
                path,
                path.relative_to(root).as_posix(),
            )

    upload_bytes(
        destination,
        buffer.getvalue(),
        overwrite=False,
    )

    print(
        f"Snapshot persistido: {destination}",
        flush=True,
    )


def restore_tree(source, root):

    try:
        content = download_bytes(source)

    except NotFound:
        return False

    root = Path(root)
    root.parent.mkdir(parents=True, exist_ok=True)

    with TemporaryDirectory(
        dir=root.parent,
        prefix=".restore_",
    ) as temporary:

        staging = Path(temporary) / "snapshot"
        staging.mkdir()

        with zipfile.ZipFile(
            io.BytesIO(content)
        ) as archive:

            seen = set()

            for entry in archive.infolist():

                relative = PurePosixPath(entry.filename)

                if (
                    relative.is_absolute()
                    or ".." in relative.parts
                    or not relative.parts
                    or relative in seen
                ):
                    raise ValueError(
                        f"Ruta ZIP no válida: {entry.filename}"
                    )

                seen.add(relative)

                destination = staging.joinpath(
                    *relative.parts
                )

                if entry.is_dir():
                    destination.mkdir(
                        parents=True,
                        exist_ok=True,
                    )
                    continue

                destination.parent.mkdir(
                    parents=True,
                    exist_ok=True,
                )

                with archive.open(entry) as source_file:
                    with destination.open("wb") as target:
                        shutil.copyfileobj(
                            source_file,
                            target,
                        )

        if root.exists():
            shutil.rmtree(root)

        staging.rename(root)

    print(
        f"Snapshot recuperado: {source}",
        flush=True,
    )

    return True


def capture_destination(context):

    if context["pipeline"] not in {
        "warlog",
        "currentwar",
    }:
        raise ValueError(
            "CWL requiere persistencia acumulativa"
        )

    return (
        f"{CAPTURES_ROOT}/"
        f"{context['run_id']}.zip"
    )


def capture_directory(context):

    from scripts.orchestration.run_context import (
        resolve_data_path,
    )

    expected = (
        f"runs/{context['run_id']}/captures"
    )

    if context["capture_root"] != expected:
        raise ValueError(
            "Directorio de capturas inesperado"
        )

    return resolve_data_path(expected)


def persist_capture(context):

    persist_tree(
        capture_directory(context),
        capture_destination(context),
    )


def restore_capture(context, required=False):

    found = restore_tree(
        capture_destination(context),
        capture_directory(context),
    )

    if required and not found:
        raise RuntimeError(
            "No existe el snapshot remoto de capturas"
        )

    return found


def batch_destination(run_id, season, batch):

    return (
        f"{CONTEXTS_ROOT}/"
        f"{run_id}.{season}.{batch}.zip"
    )


def persist_batch(run_id, season, batch, folder):

    persist_tree(
        folder,
        batch_destination(
            run_id,
            season,
            batch,
        ),
    )


def restore_batches(context, required=False):

    restored = []

    for key in context["reserved_batches"]:

        season, batch = key.split("/")

        folder = EXPORT_ROOT / season / batch

        if (folder / "manifest_ingesta.json").is_file():
            restored.append(folder)
            continue

        found = restore_tree(
            batch_destination(
                context["run_id"],
                season,
                batch,
            ),
            folder,
        )

        if found:

            if not (
                folder / "manifest_ingesta.json"
            ).is_file():
                raise RuntimeError(
                    f"Snapshot de lote incompleto: {key}"
                )

            restored.append(folder)

        elif required:
            raise RuntimeError(
                f"No existe el snapshot remoto: {key}"
            )

    return restored
