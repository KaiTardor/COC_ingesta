"""Utilidades compartidas para acceder a la API de Clash of Clans."""

import json
import os
import re

from getpass import getpass
from time import sleep
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

from scripts.common.config import BASE


TAG_PATTERN = r"[0289PYLQGRJCUV]+"


def normalize_tag(value, strict=False, require_prefix=False):
    if not isinstance(value, str):
        raise ValueError(f"Tag no válido: {value!r}")

    if require_prefix:
        if not value.startswith("#"):
            raise ValueError(f"Tag no válido: {value!r}")

        tag = value[1:].upper()

    else:
        tag = value.strip().upper().lstrip("#")

    pattern = (
        TAG_PATTERN
        if strict
        else r"[A-Z0-9]+"
    )

    if not re.fullmatch(pattern, tag):
        raise ValueError(f"Tag no válido: {value!r}")

    return "#" + tag


def get_token(interactive=True):
    token = os.getenv(
        "COC_API_TOKEN", ""
    ).strip()

    if not token and interactive:
        token = getpass("Token API: ").strip()

    if not token:
        raise ValueError(
            "Define COC_API_TOKEN en el entorno"
        )

    return token


def fetch_json(url, token):
    request = Request(
        url,
        headers={
            "Authorization": f"Bearer {token}"
        },
    )

    for attempt in range(4):
        try:
            with urlopen(
                request,
                timeout=20,
            ) as response:
                return json.load(response)

        except HTTPError as error:
            if (
                attempt == 3
                or error.code not in {
                    429, 500, 502, 503, 504
                }
            ):
                raise

        except (URLError, TimeoutError):
            if attempt == 3:
                raise

        sleep(2 ** attempt)