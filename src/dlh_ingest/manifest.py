"""Manifesto por partição da landing: <fonte>/<entidade>/dt=YYYY-MM-DD/_manifest.json.

Metadados para linhagem, auditoria e reprocessamento (formato "manifest_version" 2):

- dataset: identificação e URI da partição;
- contract: contrato da fonte (publicador, URL, licença, frequência, formato, versão);
- last_run / last_code: a execução e o código que alteraram a partição por último
  (AWS Batch, Airflow, commit do git, imagem, versões);
- files: por arquivo, a versão na origem, metadados da origem (recurso do CKAN, ETag do
  WebDAV, licença), bytes, SHA-256 e qual execução e commit o gravou;
- totals: arquivos e bytes da partição.

Só é regravado quando algum arquivo da partição muda (ou ainda não existe): execuções sem
novidade não mexem nele. Arquivos que começam com "_" são ignorados pelo refine, que copia
deste manifesto a origem de cada arquivo para o manifesto do bronze.
Horários em UTC-3 (America/Sao_Paulo).
"""

from __future__ import annotations

import json
import logging
from dataclasses import dataclass

from dlh_ingest.dedup import partition_prefix
from dlh_ingest.runinfo import code_info, run_info, run_ref
from dlh_ingest.sources.base import DownloadItem, Source
from dlh_ingest.storage import Sink
from dlh_ingest.timeutil import now as local_now

log = logging.getLogger(__name__)

MANIFEST = "_manifest.json"
MANIFEST_VERSION = "2.0"


@dataclass(frozen=True)
class WriteResult:
    bytes: int
    sha256: str


@dataclass(frozen=True)
class ItemOutcome:
    item: DownloadItem
    written: WriteResult | None  # None = não baixado (versão da origem igual)
    # written | skipped | unchanged (mesmo conteúdo, mesma partição) | identical (não guardado)
    status: str = "written"
    identical_to: str | None = None


def update_manifests(sink: Sink, outcomes: list[ItemOutcome], *, source: Source, batch_id: str) -> list[str]:
    """Atualiza o manifesto de cada partição tocada. Retorna as chaves regravadas."""
    by_partition: dict[str, list[ItemOutcome]] = {}
    for outcome in outcomes:
        by_partition.setdefault(partition_prefix(outcome.item), []).append(outcome)

    now = local_now().isoformat()
    ref = {**run_ref(), "batch_id": batch_id}
    written_keys = []
    for prefix, group in sorted(by_partition.items()):
        key = prefix + MANIFEST
        raw = sink.read_text(key)
        manifest = json.loads(raw) if raw else {}
        files: dict = manifest.get("files", {})
        changed = raw is None or manifest.get("manifest_version") != MANIFEST_VERSION

        for outcome in group:
            item = outcome.item
            if outcome.status == "unchanged" and item.filename in files:
                entry = files[item.filename]
                entry["version"] = item.version
                entry["source_metadata"] = item.source_metadata
                entry["checked_at"] = now
                entry["last_check_run"] = ref
                changed = True
            elif outcome.status == "identical":
                files[item.filename] = {
                    "version": item.version,
                    "bytes": outcome.written.bytes,
                    "sha256": outcome.written.sha256,
                    "stored": False,
                    "identical_to": outcome.identical_to,
                    "identical_to_uri": sink.describe(outcome.identical_to),
                    "source_url": item.url,
                    "source_metadata": item.source_metadata,
                    "checked_at": now,
                    "run": ref,
                }
                changed = True
            elif outcome.written is not None:
                files[item.filename] = {
                    "version": item.version,
                    "bytes": outcome.written.bytes,
                    "sha256": outcome.written.sha256,
                    "source_url": item.url,
                    "source_metadata": item.source_metadata,
                    "ingested_at": now,
                    "run": ref,
                }
                changed = True
            elif item.filename not in files:
                # Já estava na landing antes do manifesto existir: sem hash nem execução.
                files[item.filename] = {
                    "version": item.version,
                    "bytes": item.size,
                    "sha256": None,
                    "source_url": item.url,
                    "source_metadata": item.source_metadata,
                    "ingested_at": None,
                    "run": None,
                }
                changed = True
            else:
                # Manifesto antigo (v1): migra os campos sem perder o histórico.
                entry = files[item.filename]
                if "bytes" not in entry:
                    entry["bytes"] = entry.pop("size", item.size)
                    entry.setdefault("sha256", None)
                    entry.setdefault("source_metadata", item.source_metadata)
                    old_batch = entry.pop("batch_id", None)
                    entry.setdefault("run", {"batch_id": old_batch} if old_batch else None)

        if not changed:
            continue
        first = group[0].item
        manifest = {
            "manifest_version": MANIFEST_VERSION,
            "layer": "landing",
            "dataset": {
                "id": f"landing.{first.fonte}.{first.entidade}",
                "fonte": first.fonte,
                "entidade": first.entidade,
                "dt": first.dt.isoformat(),
                "uri": sink.describe(prefix),
            },
            "contract": source.contract(),
            "updated_at": now,
            "last_run": {**run_info(), "batch_id": batch_id},
            "last_code": code_info(),
            "totals": {
                "files": sum(1 for f in files.values() if not f.get("identical_to")),
                "bytes": sum((f.get("bytes") or 0) for f in files.values() if not f.get("identical_to")),
                "identical_files": sum(1 for f in files.values() if f.get("identical_to")),
            },
            "files": dict(sorted(files.items())),
        }
        sink.write_text(key, json.dumps(manifest, ensure_ascii=False, indent=2))
        log.info("manifesto atualizado: %s", sink.describe(key))
        written_keys.append(key)
    return written_keys
