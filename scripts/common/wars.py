"""Transformación compartida de guerras normales."""

from datetime import datetime, timezone

from scripts.common.api import normalize_tag


def normalizar_tag(tag):
    return normalize_tag(tag, require_prefix=True)


def fila_exportada(registro, clan, mes, origen):
    payload = registro["payload"]
    final = payload["endTime"]
    formato = "%Y%m%dT%H%M%S.%fZ" if "." in final else "%Y%m%dT%H%M%SZ"
    fin = datetime.strptime(final, formato).replace(tzinfo=timezone.utc)
    if registro["month"] != mes or fin.strftime("%Y-%m") != mes:
        raise ValueError(f"Una guerra de {clan} termina fuera de {mes}")
    if normalizar_tag(registro["clan_tag"]) != clan or normalizar_tag(payload["clan"]["tag"]) != clan:
        raise ValueError(f"El clan de una guerra no coincide con {clan}")
    rival = normalizar_tag(registro["opponent_tag"])
    if rival == clan or normalizar_tag(payload["opponent"]["tag"]) != rival:
        raise ValueError(f"Rival incorrecto para {clan} en {final}")
    if payload.get("attacksPerMember") != 2 or payload.get("result") not in {"win", "lose", "tie"}:
        raise ValueError(f"Registro ajeno al filtro de guerras normales para {clan} en {final}")

    fin_utc = fin.isoformat(timespec="microseconds")
    tags = sorted((clan, rival))
    return {
        "season": mes,
        "war_id": f"{fin_utc}|{tags[0]}|{tags[1]}",
        "clan_tag": clan,
        "opponent_tag": rival,
        "end_time_utc": fin_utc,
        "source_path": origen,
        "payload": payload,
    }
