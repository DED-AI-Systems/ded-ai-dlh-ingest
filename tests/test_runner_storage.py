from __future__ import annotations

from datetime import date

import boto3
import httpx
import pytest

from dlh_ingest.runner import ingest_item, run_source
from dlh_ingest.sources.base import DownloadItem, Source
from dlh_ingest.storage import LocalSink, S3Sink, landing_key

PAYLOAD = b"x" * (3 * 1024 * 1024 + 17)
PAYLOAD_SIZE = len(PAYLOAD)


def item(version="v1", size=PAYLOAD_SIZE) -> DownloadItem:
    return DownloadItem(
        fonte="teste",
        entidade="arquivo",
        dt=date(2026, 12, 1),
        filename="a.zip",
        url="https://origem/a.zip",
        version=version,
        size=size,
    )


def counting_handler(counter: dict):
    def handler(request: httpx.Request) -> httpx.Response:
        counter["n"] = counter.get("n", 0) + 1
        return httpx.Response(200, content=PAYLOAD)

    return handler


def test_landing_key():
    assert (
        landing_key("rfb", "cnpj_empresas", date(2026, 12, 1), "Empresas0.zip")
        == "rfb/cnpj_empresas/dt=2026-12-01/Empresas0.zip"
    )


def test_local_sink_idempotent(make_ctx, tmp_path):
    calls = {}
    ctx = make_ctx(counting_handler(calls))
    sink = LocalSink(tmp_path)
    assert ingest_item(ctx, sink, item()) == len(PAYLOAD)
    assert ingest_item(ctx, sink, item()) is None  # mesma versão: pula
    assert ingest_item(ctx, sink, item("v2")) == len(PAYLOAD)  # origem mudou
    assert ingest_item(ctx, sink, item("v2"), force=True) == len(PAYLOAD)
    assert calls["n"] == 3
    assert (tmp_path / "teste/arquivo/dt=2026-12-01/a.zip").read_bytes() == PAYLOAD


def test_size_mismatch_fails_after_retries(make_ctx, tmp_path):
    ctx = make_ctx(counting_handler({}))
    with pytest.raises(httpx.TransportError, match="tamanho divergente"):
        ingest_item(ctx, LocalSink(tmp_path), item(size=1))


def test_s3_sink_streaming_multipart(make_ctx):
    try:
        import cryptography.x509  # noqa: F401  (dependência do moto)
        from moto import mock_aws
    except ImportError as exc:  # moto/cryptography ainda sem wheel para o Python em uso
        pytest.skip(f"moto indisponível: {exc}")
    with mock_aws():
        _s3_roundtrip(make_ctx)


def _s3_roundtrip(make_ctx):
    s3 = boto3.client("s3", region_name="us-east-1")
    s3.create_bucket(Bucket="landing")
    sink = S3Sink("landing", region="us-east-1", chunk_mb=5, concurrency=2, client=s3)
    ctx = make_ctx(lambda r: httpx.Response(200, content=PAYLOAD * 3))

    big = item(size=len(PAYLOAD) * 3)
    assert ingest_item(ctx, sink, big) == len(PAYLOAD) * 3
    key = "teste/arquivo/dt=2026-12-01/a.zip"
    obj = s3.get_object(Bucket="landing", Key=key)
    assert obj["Body"].read() == PAYLOAD * 3
    assert obj["Metadata"]["source-version"] == "v1"
    assert sink.get_version(key) == "v1"
    assert sink.get_version("nao/existe") is None
    assert ingest_item(ctx, sink, big) is None


class Broken(Source):
    name = "broken"
    description = "falha no plan"

    def plan(self, ctx):
        raise RuntimeError("origem fora do ar")


def test_run_source_reports_errors(make_ctx, tmp_path):
    result = run_source(Broken(), make_ctx(counting_handler({})), LocalSink(tmp_path))
    assert not result.ok and "origem fora do ar" in result.error
