"""Persistencia remota de archivos en Unity Catalog Volumes."""

import hashlib
import io
import json
import os

from pathlib import Path
from uuid import UUID

from databricks.sdk.errors import NotFound

from scripts.common.config import CATALOG, RAW_CATALOG
from scripts.common.databricks import (
    workspace_client,
    retry_http,
)
from scripts.common.files import write_json_atomically


ROOT = f"/Volumes/{CATALOG}/landing"

RAW_ROOT = f"/Volumes/{RAW_CATALOG}/landing/raw_files"
CAPTURES_ROOT = f"{ROOT}/captures"
CONTEXTS_ROOT = f"{ROOT}/run_contexts"


def enabled():
    return os.getenv(
        "COC_REMOTE_STORAGE", "false"
    ).lower() in {"1", "true", "yes"}


def download_bytes(remote_path):

    def download():
        client = workspace_client()

        with client.files.download(
            remote_path
        ).contents as stream:

            return stream.read()

    return retry_http(download)


def upload_bytes(remote_path, content, overwrite=False):

    client = workspace_client()

    client.files.upload(
        remote_path,
        io.BytesIO(content),
        overwrite=overwrite,
    )

    actual = download_bytes(remote_path)

    if hashlib.sha256(actual).digest() != (
        hashlib.sha256(content).digest()
    ):
        raise RuntimeError(
            f"Integridad remota incorrecta: {remote_path}"
        )


def list_directory(remote_path):

    def read():
        return list(
            workspace_client()
            .files.list_directory_contents(
                remote_path
            )
        )

    try:
        return retry_http(read)

    except NotFound:
        return []


def remote_context_path(run_id):
    run_id = str(UUID(str(run_id)))

    return f"{CONTEXTS_ROOT}/{run_id}.json"


def save_context(context, local_path):

    content = json.dumps(
        context,
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
    ).encode("utf-8")

    if enabled():

        upload_bytes(
            remote_context_path(
                context["run_id"]
            ),
            content,
            overwrite=True,
        )

    local_path = Path(local_path)

    local_path.parent.mkdir(
        parents=True,
        exist_ok=True,
    )

    write_json_atomically(
        local_path,
        context,
    )


def restore_context(run_id, local_path):

    content = download_bytes(
        remote_context_path(run_id)
    )

    context = json.loads(content)

    if context["run_id"] != str(run_id):
        raise RuntimeError(
            "Contexto remoto incoherente"
        )

    local_path = Path(local_path)

    local_path.parent.mkdir(
        parents=True,
        exist_ok=True,
    )

    write_json_atomically(
        local_path,
        context,
    )

    return context


def remote_batches(season):

    entries = list_directory(
        f"{RAW_ROOT}/{season}"
    )

    return [
        entry.name.rstrip("/")
        for entry in entries
        if entry.is_directory and entry.name
    ]
