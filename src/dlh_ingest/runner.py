"""Executa uma fonte: planeja, pula o que não mudou, baixa em streaming e grava na landing."""

from __future__ import annotations

import logging
import time
from collections.abc import Iterator
from dataclasses import dataclass, field

import httpx

from dlh_ingest.http import with_retry
from dlh_ingest.manifest import ItemOutcome, update_manifests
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


def ingest_item(ctx: RunContext, sink: Sink, item: DownloadItem, *, force: bool = False) -> int | None:
    """Grava um arquivo na landing. Retorna bytes gravados, ou None se foi pulado."""
    key = landing_key(item.fonte, item.entidade, item.dt, item.filename)
    if not force and sink.get_version(key) == item.version:
        log.info("sem mudança, pulando %s", sink.describe(key))
        return None

    def attempt() -> int:
        written = sink.put_stream(key, _download(ctx.client, item), version=item.version, source_url=item.url)
        if item.size and written != item.size:
            raise httpx.TransportError(f"tamanho divergente: esperado {item.size}, recebido {written}")
        return written

    started = time.monotonic()
    written = with_retry(attempt, attempts=ctx.settings.http_retries, what=f"download {item.filename}")
    elapsed = max(time.monotonic() - started, 0.001)
    log.info(
        "gravado %s (%.1f MB em %.0fs, %.1f MB/s)",
        sink.describe(key),
        written / 1e6,
        elapsed,
        written / 1e6 / elapsed,
    )
    return written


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
    for item in items:
        key = landing_key(item.fonte, item.entidade, item.dt, item.filename)
        if dry_run:
            log.info("[dry-run] %s <- %s (%s bytes)", sink.describe(key), item.url, item.size)
            continue
        try:
            written = ingest_item(ctx, sink, item, force=force)
        except Exception as exc:
            log.exception("falha em %s", key)
            result.failed[key] = f"{type(exc).__name__}: {exc}"
            continue
        outcomes.append(ItemOutcome(item, written))
        if written is None:
            result.skipped.append(key)
        else:
            result.written.append(key)
            result.bytes += written

    if outcomes:
        try:
            result.manifests = update_manifests(sink, outcomes, source=source.name, batch_id=ctx.batch_id)
        except Exception as exc:
            log.exception("falha ao gravar os manifestos de %s", source.name)
            result.failed["_manifest.json"] = f"{type(exc).__name__}: {exc}"

    result.seconds = time.monotonic() - started
    return result
