"""Deduplicação por conteúdo: arquivo idêntico (mesmo SHA-256) ao último já guardado é ignorado.

A versão da origem (ETag, last_modified) evita baixar o que não mudou. Mas a origem pode
republicar o mesmo conteúdo com outra data, ou o mesmo arquivo pode reaparecer numa
partição nova (ex.: tabela de países igual de um mês para o outro). Nesses casos o
conteúdo é comparado pelo SHA-256 com a última cópia guardada daquele arquivo, lida dos
manifestos da landing:

- mesma partição e mesmo conteúdo: os dados não mudam ("unchanged"); o manifesto registra
  a nova versão da origem e quando foi conferido;
- partição nova com conteúdo igual ao da última cópia ("identical"): o objeto recém-gravado
  é apagado e o manifesto da partição registra "identical_to" com a chave da cópia
  original. Execuções seguintes nem baixam de novo enquanto a versão da origem não mudar.
"""

from __future__ import annotations

import json
import logging
import re
from dataclasses import dataclass

from dlh_ingest.sources.base import DownloadItem
from dlh_ingest.storage import Sink

log = logging.getLogger(__name__)

MANIFEST = "_manifest.json"
_DT = re.compile(r"/dt=(\d{4}-\d{2}-\d{2})/_manifest\.json$")


@dataclass(frozen=True)
class StoredCopy:
    key: str  # chave na landing do arquivo com o conteúdo
    sha256: str


def partition_prefix(item: DownloadItem) -> str:
    return f"{item.fonte}/{item.entidade}/dt={item.dt.isoformat()}/"


class ManifestIndex:
    """Lê os manifestos da landing sob demanda, com cache durante a execução."""

    def __init__(self, sink: Sink):
        self.sink = sink
        self._manifests: dict[str, dict] = {}
        self._entity_manifests: dict[str, list[str]] = {}

    def manifest(self, prefix: str) -> dict:
        if prefix not in self._manifests:
            try:
                raw = self.sink.read_text(prefix + MANIFEST)
                self._manifests[prefix] = json.loads(raw) if raw else {}
            except Exception:  # manifesto é metadado: nunca impede o download
                log.warning("não consegui ler %s%s", prefix, MANIFEST, exc_info=True)
                self._manifests[prefix] = {}
        return self._manifests[prefix]

    def entry(self, item: DownloadItem) -> dict | None:
        return self.manifest(partition_prefix(item)).get("files", {}).get(item.filename)

    def _partitions_of(self, item: DownloadItem) -> list[str]:
        """Prefixos das partições da entidade com manifesto, da mais recente para a mais antiga."""
        entity = f"{item.fonte}/{item.entidade}/"
        if entity not in self._entity_manifests:
            found = []
            for key in self.sink.list_keys(entity):
                m = _DT.search(key)
                if m:
                    found.append((m.group(1), key.removesuffix(MANIFEST)))
            self._entity_manifests[entity] = [prefix for _, prefix in sorted(found, reverse=True)]
        return self._entity_manifests[entity]

    def latest_copy(self, item: DownloadItem) -> StoredCopy | None:
        """Última cópia guardada do arquivo em OUTRA partição da entidade."""
        current = partition_prefix(item)
        for prefix in self._partitions_of(item):
            if prefix == current:
                continue
            entry = self.manifest(prefix).get("files", {}).get(item.filename)
            if not entry or not entry.get("sha256"):
                continue
            original = entry.get("identical_to") or (prefix + item.filename)
            return StoredCopy(original, entry["sha256"])
        return None
