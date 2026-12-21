"""Contrato das fontes.

Uma fonte só *planeja*: descobre o que existe na origem e devolve a lista de arquivos
(DownloadItem). O runner cuida do resto (pular o que já está na landing, baixar em
streaming, retry, upload). Para criar uma integração nova:

1. crie um módulo em dlh_ingest/sources/ com uma subclasse de Source;
2. registre a classe em dlh_ingest/sources/__init__.py.
"""

from __future__ import annotations

import os
import re
import uuid
from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from datetime import date

import httpx

from dlh_ingest.config import Settings


@dataclass(frozen=True)
class DownloadItem:
    fonte: str
    entidade: str
    dt: date
    filename: str
    url: str
    # Identifica a versão do arquivo na origem (ETag, last_modified, tamanho...).
    # Se for igual à gravada na landing, o arquivo é pulado.
    version: str
    size: int | None = None
    auth: tuple[str, str] | None = field(default=None, repr=False)


@dataclass
class RunContext:
    settings: Settings
    client: httpx.Client
    # Referência opcional da execução: "YYYY-MM" para fontes mensais.
    ref: str | None = None
    entities: list[str] = field(default_factory=list)
    # ID da execução gravado nos manifestos: o job do AWS Batch ou um UUID local.
    batch_id: str = field(default_factory=lambda: os.environ.get("AWS_BATCH_JOB_ID") or uuid.uuid4().hex)


class Source(ABC):
    name: str
    description: str

    @abstractmethod
    def plan(self, ctx: RunContext) -> list[DownloadItem]: ...


_REF = re.compile(r"^(\d{4})-(\d{2})$")


def parse_ref(ref: str) -> date:
    match = _REF.match(ref)
    if not match:
        raise ValueError(f"Referência inválida {ref!r}: use YYYY-MM")
    return date(int(match.group(1)), int(match.group(2)), 1)


def months_back(today: date, n: int) -> list[date]:
    """Os n meses mais recentes, incluindo o atual, do mais novo para o mais antigo."""
    out, y, m = [], today.year, today.month
    for _ in range(max(n, 1)):
        out.append(date(y, m, 1))
        y, m = (y, m - 1) if m > 1 else (y - 1, 12)
    return out


def slug(value: str) -> str:
    return re.sub(r"[^a-z0-9]+", "_", value.lower()).strip("_")
