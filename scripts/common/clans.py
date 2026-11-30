"""Utilidades para identificar clanes en los datos recopilados."""

import json

from scripts.common.api import normalize_tag


def clan_tags(groups_file, month):
    tags = set()

    with groups_file.open(
        encoding="utf-8-sig"
    ) as records:

        for line in records:
            if not line.strip():
                continue

            record = json.loads(line)

            if record.get("season") != month:
                continue

            for clan in record["payload"]["clans"]:
                tag = normalize_tag(
                    clan["tag"]
                )

                tags.add(tag)

    return sorted(tags)