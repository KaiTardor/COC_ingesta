"""Procesa un lote de solicitudes de seguimiento de clanes."""

from collections import defaultdict
from urllib.error import HTTPError, URLError

from scripts.common.api import normalize_tag
from scripts.tracking.activar_clan import build_merge


def process_requests(requests, *, lookup_clan, execute_merge):
    """Devuelve el estado por solicitud cuando termina el MERGE.

    La cola debe guardar activation_started_at antes del primer intento
    de activación y devolver la misma fecha con zona horaria en cada
    reintento. El llamante confirma los estados al recibir el resultado.
    """
    by_tag = defaultdict(list)
    request_ids = set()
    for request in requests:
        request_id = request["id"]
        if request_id in request_ids:
            raise ValueError(f"ID de solicitud repetido: {request_id}")
        request_ids.add(request_id)
        tag = normalize_tag(request["clan_tag"], strict=True)
        timestamp = request["activation_started_at"]
        if timestamp.utcoffset() is None:
            raise ValueError("Fecha de activación sin zona horaria")
        by_tag[tag].append((request_id, timestamp))

    results = {}
    activations = {}
    for tag, requests_for_tag in by_tag.items():
        try:
            lookup_clan(tag)
        except HTTPError as error:
            if error.code == 404:
                status = "not_found"
            elif error.code == 429 or 500 <= error.code < 600:
                status = "pending"
            else:
                raise
        except (URLError, TimeoutError):
            status = "pending"
        else:
            activations[tag] = max(timestamp for _, timestamp in requests_for_tag)
            status = "active"

        for request_id, _ in requests_for_tag:
            results[request_id] = status

    if activations:
        execute_merge(build_merge(activations, requested_at_by_tag=activations))

        from scripts.tracking.recovery_requests import register_requests

        register_requests(list(activations))

    return results
