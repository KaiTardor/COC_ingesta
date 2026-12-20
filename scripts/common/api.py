"""Utilidades compartidas para acceder a la API de Clash of Clans."""

import json
import os
import re

from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import asdict, dataclass
from getpass import getpass
from time import sleep, time
from typing import Iterator
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

from scripts.common.config import BASE


TAG_PATTERN = r"[0289PYLQGRJCUV]+"

RETRYABLE_STATUS = {429, 500, 502, 503, 504}


class RequestBudgetExceeded(RuntimeError):
    """El presupuesto de peticiones de la ejecución se ha agotado."""


class RateLimitExceeded(RequestBudgetExceeded):
    """Se agotaron los reintentos permitidos tras HTTP 429."""


@dataclass
class RequestUsage:
    """Contabilidad de peticiones, persistible en el contexto de la ejecución."""

    limit: int | None = None
    max_429_retries: int = 2
    requests: int = 0
    retries_429: int = 0
    exhausted: bool = False
    deadline_at: float | None = None

    def as_dict(self):
        return asdict(self)

    @classmethod
    def from_dict(cls, value):
        if not isinstance(value, dict):
            return cls()
        known = {name: value[name] for name in cls().__dict__ if name in value}
        return cls(**known)

    def check(self):
        if self.deadline_at is not None and time() >= self.deadline_at:
            raise RequestBudgetExceeded("Tiempo de extracción agotado")
        if self.limit is not None and self.requests >= self.limit:
            self.exhausted = True
            raise RequestBudgetExceeded(
                f"Presupuesto de {self.limit} peticiones API agotado"
            )


_request_usage: ContextVar[RequestUsage | None] = ContextVar(
    "coc_request_usage", default=None
)


@contextmanager
def request_budget(usage: RequestUsage) -> Iterator[RequestUsage]:
    """Activa un presupuesto sólo dentro del bloque; fuera no cambia nada."""
    token = _request_usage.set(usage)
    try:
        yield usage
    finally:
        _request_usage.reset(token)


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

    usage = _request_usage.get()

    for attempt in range(4):
        if usage is not None:
            usage.check()
            usage.requests += 1
        try:
            with urlopen(
                request,
                timeout=20,
            ) as response:
                return json.load(response)

        except HTTPError as error:
            if usage is not None and error.code == 429:
                usage.retries_429 += 1
                if usage.retries_429 > usage.max_429_retries:
                    raise RateLimitExceeded(
                        f"HTTP 429 reintentado {usage.retries_429} veces; límite {usage.max_429_retries}"
                    ) from error
            if attempt == 3 or error.code not in RETRYABLE_STATUS:
                raise

        except (URLError, TimeoutError):
            if attempt == 3:
                raise

        sleep(2 ** attempt)
