"""Executa uma fonte: planeja, pula o que não mudou, baixa em streaming e grava na landing."""

from __future__ import annotations

import hashlib
import logging
import time
from collections.abc import Iterator
from dataclasses import dataclass, field

import httpx

from dlh_ingest.dedup import ManifestIndex
from dlh_ingest.http import with_retry
from dlh_ingest.manifest import ItemOutcome, WriteResult, update_manifests
from dlh_ingest.runinfo import run_ref
from dlh_ingest.sources.base import DownloadItem, RunContext, Source
from dlh_ingest.storage import Sink, landing_key

log = logging.getLogger(__name__)

CHUNK = 1024 * 1024


@dataclass
class SourceResult:
    source: str
    planned: int = 0
    written: list[str] = field(default_factory=list)
    skipped: list[str] = field(default_factory=list)
    unchanged: list[str] = field(default_factory=list)  # baixado de novo, conteúdo igual (mesma partição)
    identical: list[str] = field(default_factory=list)  # igual à última cópia: não guardado
    failed: dict[str, str] = field(default_factory=dict)
    manifests: list[str] = field(default_factory=list)
    bytes: int = 0
    seconds: float = 0.0
    error: str | None = None

    @property
    def ok(self) -> bool:
        return self.error is None and not self.failed

    def as_dict(self) -> dict:
        return {
            "source": self.source,
            "ok": self.ok,
            "planned": self.planned,
            "written": len(self.written),
            "skipped": len(self.skipped),
            "unchanged": len(self.unchanged),
            "identical": len(self.identical),
            "failed": self.failed,
            "manifests": len(self.manifests),
            "bytes": self.bytes,
            "seconds": round(self.seconds, 1),
            "error": self.error,
        }


def _download(client: httpx.Client, item: DownloadItem) -> Iterator[bytes]:
    with client.stream("GET", item.url, auth=item.auth) as resp:
        resp.raise_for_status()
        yield from resp.iter_bytes(CHUNK)


class _Sha256:
    """Calcula o SHA-256 enquanto os blocos passam para o upload (sem reler o arquivo)."""

    def __init__(self, chunks: Iterator[bytes]):
        self.chunks = chunks
        self.digest = hashlib.sha256()

    def __iter__(self) -> Iterator[bytes]:
        for chunk in self.chunks:
            self.digest.update(chunk)
            yield chunk


def ingest_item(
    ctx: RunContext, sink: Sink, item: DownloadItem, *, force: bool = False
) -> WriteResult | None:
    """Grava um arquivo na landing. Retorna bytes e SHA-256 gravados, ou None se foi pulado."""
    key = landing_key(item.fonte, item.entidade, item.dt, item.filename)
    if not force and sink.get_version(key) == item.version:
        log.info("sem mudança, pulando %s", sink.describe(key))
        return None

    ref = run_ref()
    extra = {"batch-id": ctx.batch_id, "git-commit": ref["git_commit"] or "", "job-version": ref["version"]}

    def attempt() -> WriteResult:
        hashed = _Sha256(_download(ctx.client, item))
        written = sink.put_stream(key, hashed, version=item.version, source_url=item.url, extra=extra)
        if item.size and written != item.size:
            raise httpx.TransportError(f"tamanho divergente: esperado {item.size}, recebido {written}")
        return WriteResult(written, hashed.digest.hexdigest())

    started = time.monotonic()
    result = with_retry(attempt, attempts=ctx.settings.http_retries, what=f"download {item.filename}")
    elapsed = max(time.monotonic() - started, 0.001)
    log.info(
        "gravado %s (%.1f MB em %.0fs, %.1f MB/s, sha256 %s)",
        sink.describe(key),
        result.bytes / 1e6,
        elapsed,
        result.bytes / 1e6 / elapsed,
        result.sha256[:16],
    )
    return result


def _ingest_dedup(
    ctx: RunContext, sink: Sink, index: ManifestIndex, item: DownloadItem, key: str, *, force: bool
) -> ItemOutcome:
    """Baixa o arquivo e descarta o conteúdo idêntico ao já guardado (veja dedup.py)."""
    entry = index.entry(item) or {}
    if not force and entry.get("identical_to") and entry.get("version") == item.version:
        log.info("já conferido como idêntico a %s, pulando %s", entry["identical_to"], sink.describe(key))
        return ItemOutcome(item, None, "skipped")

    written = ingest_item(ctx, sink, item, force=force)
    if written is None:
        return ItemOutcome(item, None, "skipped")
    if force:
        return ItemOutcome(item, written, "written")

    if entry.get("sha256") == written.sha256 and not entry.get("identical_to"):
        log.info("conteúdo igual ao já guardado em %s (nova versão da origem)", sink.describe(key))
        return ItemOutcome(item, written, "unchanged")

    previous = index.latest_copy(item)
    if previous and previous.sha256 == written.sha256 and previous.key != key:
        sink.delete(key)
        log.info("conteúdo idêntico a %s: %s não foi guardado", sink.describe(previous.key), key)
        return ItemOutcome(item, written, "identical", identical_to=previous.key)
    return ItemOutcome(item, written, "written")


def run_source(
    source: Source, ctx: RunContext, sink: Sink, *, force: bool = False, dry_run: bool = False
) -> SourceResult:
    result = SourceResult(source=source.name)
    started = time.monotonic()
    try:
        items = source.plan(ctx)
    except Exception as exc:
        log.exception("falha ao planejar %s", source.name)
        result.error = f"{type(exc).__name__}: {exc}"
        result.seconds = time.monotonic() - started
        return result

    result.planned = len(items)
    outcomes: list[ItemOutcome] = []
    index = ManifestIndex(sink)
    for item in items:
        key = landing_key(item.fonte, item.entidade, item.dt, item.filename)
        if dry_run:
            log.info("[dry-run] %s <- %s (%s bytes)", sink.describe(key), item.url, item.size)
            continue
        try:
            outcome = _ingest_dedup(ctx, sink, index, item, key, force=force)
        except Exception as exc:
            log.exception("falha em %s", key)
            result.failed[key] = f"{type(exc).__name__}: {exc}"
            continue
        outcomes.append(outcome)
        if outcome.status == "skipped":
            result.skipped.append(key)
        elif outcome.status == "unchanged":
            result.unchanged.append(key)
        elif outcome.status == "identical":
            result.identical.append(key)
        else:
            result.written.append(key)
            result.bytes += outcome.written.bytes

    if outcomes:
        try:
            result.manifests = update_manifests(sink, outcomes, source=source, batch_id=ctx.batch_id)
        except Exception as exc:
            log.exception("falha ao gravar os manifestos de %s", source.name)
            result.failed["_manifest.json"] = f"{type(exc).__name__}: {exc}"

    result.seconds = time.monotonic() - started
    return result
