"""Manifesto por partição da landing: <fonte>/<entidade>/dt=YYYY-MM-DD/_manifest.json.

Registra de onde veio cada arquivo da partição, qual versão da origem foi gravada, o
tamanho e qual execução gravou (horário e ID do job no AWS Batch). Junto com o
_manifest.json do bronze (refine), dá rastreabilidade ponta a ponta sem depender do log.

    {
      "fonte": "rfb", "entidade": "cnpj_empresas", "dt": "2026-12-01",
      "source": "rfb_cnpj",
      "updated_at": "2026-12-21T05:31:02-03:00",
      "batch_id": "<último job que alterou a partição>",
      "files": {
        "Empresas0.zip": {
          "version": "<etag>:<tamanho>", "size": 588448407,
          "source_url": "https://...", "ingested_at": "...", "batch_id": "..."
        }
      }
    }

O manifesto só é regravado quando algum arquivo da partição muda (ou ainda não existe):
execuções sem novidade não mexem nele. Arquivos que começam com "_" são ignorados pelo
refine, então o manifesto não vira dado no bronze.
"""

from __future__ import annotations

import json
import logging
from dataclasses import dataclass

from dlh_ingest.sources.base import DownloadItem
from dlh_ingest.storage import Sink
from dlh_ingest.timeutil import now as local_now

log = logging.getLogger(__name__)

MANIFEST = "_manifest.json"


@dataclass(frozen=True)
class ItemOutcome:
    item: DownloadItem
    written_bytes: int | None  # None = pulado (sem mudança na origem)


def partition_prefix(item: DownloadItem) -> str:
    return f"{item.fonte}/{item.entidade}/dt={item.dt.isoformat()}/"


def update_manifests(sink: Sink, outcomes: list[ItemOutcome], *, source: str, batch_id: str) -> list[str]:
    """Atualiza o manifesto de cada partição tocada. Retorna as chaves regravadas."""
    by_partition: dict[str, list[ItemOutcome]] = {}
    for outcome in outcomes:
        by_partition.setdefault(partition_prefix(outcome.item), []).append(outcome)

    now = local_now().isoformat()  # UTC-3, ex.: 2026-12-21T17:07:00.123456-03:00
    written_keys = []
    for prefix, group in sorted(by_partition.items()):
        key = prefix + MANIFEST
        raw = sink.read_text(key)
        manifest = json.loads(raw) if raw else {}
        files: dict = manifest.get("files", {})
        changed = raw is None

        for outcome in group:
            item = outcome.item
            if outcome.written_bytes is not None:
                files[item.filename] = {
                    "version": item.version,
                    "size": outcome.written_bytes,
                    "source_url": item.url,
                    "ingested_at": now,
                    "batch_id": batch_id,
                }
                changed = True
            elif item.filename not in files:
                # Já estava na landing (gravado antes do manifesto existir).
                files[item.filename] = {
                    "version": item.version,
                    "size": item.size,
                    "source_url": item.url,
                    "ingested_at": None,
                    "batch_id": None,
                }
                changed = True

        if not changed:
            continue
        first = group[0].item
        manifest = {
            "fonte": first.fonte,
            "entidade": first.entidade,
            "dt": first.dt.isoformat(),
            "source": source,
            "updated_at": now,
            "batch_id": batch_id,
            "files": dict(sorted(files.items())),
        }
        sink.write_text(key, json.dumps(manifest, ensure_ascii=False, indent=2))
        log.info("manifesto atualizado: %s", sink.describe(key))
        written_keys.append(key)
    return written_keys
