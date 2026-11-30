"""Utilidades compartidas para gestionar ficheros."""

import fcntl
import json

from contextlib import contextmanager
from tempfile import NamedTemporaryFile


def read_json(path):
    with path.open(encoding="utf-8") as stream:
        return json.load(stream)


def read_ndjson(path):
    with path.open(encoding="utf-8") as stream:
        for line in stream:
            if line.strip():
                yield json.loads(line)


def write_json_atomically(path, data):
    with NamedTemporaryFile(
        mode="w",
        encoding="utf-8",
        dir=path.parent,
        delete=False,
    ) as stream:

        from pathlib import Path

        temporary = Path(stream.name)

        try:
            json.dump(
                data,
                stream,
                ensure_ascii=False,
            )

            stream.write("\n")
            stream.close()

            temporary.replace(path)

        finally:
            temporary.unlink(missing_ok=True)


def write_ndjson(path, rows):
    with path.open(
        "w",
        encoding="utf-8",
    ) as stream:

        for row in rows:
            stream.write(
                json.dumps(
                    row,
                    ensure_ascii=False,
                    separators=(",", ":"),
                ) + "\n"
            )


@contextmanager
def lock_root(root):
    root.mkdir(
        parents=True,
        exist_ok=True,
    )

    with (root / ".extraccion.lock").open("a") as lock:

        try:
            fcntl.flock(
                lock,
                fcntl.LOCK_EX | fcntl.LOCK_NB,
            )

        except BlockingIOError:
            raise RuntimeError(
                f"Ya hay una extracción escribiendo en {root}"
            ) from None

        yield