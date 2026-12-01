"""Archiva capturas históricas locales en Databricks."""

import hashlib
import tarfile

from pathlib import Path
from tempfile import TemporaryDirectory

from scripts.common.config import DATA_ROOT, CATALOG

from scripts.common.databricks import (
    workspace_client,
    retry_http,
)


ROOT = f"/Volumes/{CATALOG}/landing/historical_archive"

DIRECTORIES = (
    "cwl",
    "wars",
    "war_details",
    "runs",
)


def sha256(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(
            stream, "sha256"
        ).hexdigest()


def remote_sha256(destination):

    def calculate():
        digest = hashlib.sha256()

        with workspace_client().files.download(
            destination
        ).contents as stream:

            while chunk := stream.read(1024 * 1024):
                digest.update(chunk)

        return digest.hexdigest()

    return retry_http(calculate)


def archive_directory(name):

    source = DATA_ROOT / name

    if not source.is_dir():
        print(f"No existe: {source}")
        return

    with TemporaryDirectory() as temporary:

        archive = Path(temporary) / f"{name}.tar.gz"

        print(f"Comprimiendo: {source}", flush=True)

        with tarfile.open(
            archive,
            "w:gz",
            compresslevel=6,
        ) as tar:

            tar.add(source, arcname=name)

        expected = sha256(archive)

        destination = (
            f"{ROOT}/{name}-{expected[:16]}.tar.gz"
        )

        print(
            f"Tamaño comprimido: "
            f"{archive.stat().st_size / 1024**2:.2f} MB",
            flush=True,
        )

        from databricks.sdk.errors import NotFound

        try:
            actual = remote_sha256(destination)

        except NotFound:

            workspace_client().files.upload_from(
                destination,
                str(archive),
                overwrite=False,
            )

            actual = remote_sha256(destination)

        if actual != expected:
            raise RuntimeError(
                f"Hash remoto incorrecto: {destination}"
            )

        print(f"VERIFICADO: {destination}")
        print(f"SHA-256: {expected}")


def main():

    for name in DIRECTORIES:
        archive_directory(name)

    print("\nArchivado completado.")
    print("No se han eliminado archivos locales.")


if __name__ == "__main__":
    main()
