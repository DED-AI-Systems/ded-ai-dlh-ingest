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
    sink.write_text("teste/_manifest.json", '{"ok": true}')
    assert sink.read_text("teste/_manifest.json") == '{"ok": true}'
    assert sink.read_text("nao/existe.json") is None


class Broken(Source):
    name = "broken"
    description = "falha no plan"

    def plan(self, ctx):
        raise RuntimeError("origem fora do ar")


def test_run_source_reports_errors(make_ctx, tmp_path):
    result = run_source(Broken(), make_ctx(counting_handler({})), LocalSink(tmp_path))
    assert not result.ok and "origem fora do ar" in result.error


class TwoPartitions(Source):
    name = "teste_fonte"
    description = "duas partições"

    def __init__(self, versions: dict[str, str]):
        self.versions = versions

    def plan(self, ctx):
        dt_a, dt_b = date(2026, 12, 1), date(2026, 12, 2)
        return [
            DownloadItem(
                "teste", "arquivo", dt_a, "a.zip", "https://origem/a.zip", self.versions["a"], PAYLOAD_SIZE
            ),
            DownloadItem(
                "teste", "arquivo", dt_a, "b.zip", "https://origem/b.zip", self.versions["b"], PAYLOAD_SIZE
            ),
            DownloadItem(
                "teste", "arquivo", dt_b, "c.zip", "https://origem/c.zip", self.versions["c"], PAYLOAD_SIZE
            ),
        ]


def read_manifest(root, dt: str) -> dict:
    import json

    return json.loads((root / f"teste/arquivo/dt={dt}/_manifest.json").read_text(encoding="utf-8"))


def test_partition_manifests(make_ctx, tmp_path):
    sink = LocalSink(tmp_path)
    versions = {"a": "v1", "b": "v1", "c": "v1"}

    ctx = make_ctx(counting_handler({}), batch_id="job-1")
    first = run_source(TwoPartitions(versions), ctx, sink)
    assert first.ok and len(first.manifests) == 2
    m = read_manifest(tmp_path, "2026-12-01")
    assert m["source"] == "teste_fonte" and m["batch_id"] == "job-1"
    assert set(m["files"]) == {"a.zip", "b.zip"}
    assert m["files"]["a.zip"]["version"] == "v1" and m["files"]["a.zip"]["size"] == PAYLOAD_SIZE
    assert m["files"]["a.zip"]["source_url"] == "https://origem/a.zip"
    assert m["updated_at"].endswith("-03:00") and m["files"]["a.zip"]["ingested_at"].endswith("-03:00")
    first_ingested = m["files"]["b.zip"]["ingested_at"]

    # Nada mudou: nenhum manifesto regravado.
    second = run_source(TwoPartitions(versions), make_ctx(counting_handler({}), batch_id="job-2"), sink)
    assert second.manifests == [] and read_manifest(tmp_path, "2026-12-01")["batch_id"] == "job-1"

    # Só a.zip mudou: só a partição dele é regravada; b.zip mantém o histórico.
    third = run_source(
        TwoPartitions({**versions, "a": "v2"}), make_ctx(counting_handler({}), batch_id="job-3"), sink
    )
    assert [k.split("/")[2] for k in third.manifests] == ["dt=2026-12-01"]
    m = read_manifest(tmp_path, "2026-12-01")
    assert m["batch_id"] == "job-3"
    assert m["files"]["a.zip"]["version"] == "v2" and m["files"]["a.zip"]["batch_id"] == "job-3"
    assert m["files"]["b.zip"]["batch_id"] == "job-1" and m["files"]["b.zip"]["ingested_at"] == first_ingested


def test_manifest_for_files_already_in_landing(make_ctx, tmp_path):
    sink = LocalSink(tmp_path)
    versions = {"a": "v1", "b": "v1", "c": "v1"}
    run_source(TwoPartitions(versions), make_ctx(counting_handler({})), sink)
    (tmp_path / "teste/arquivo/dt=2026-12-02/_manifest.json").unlink()  # landing anterior ao manifesto

    result = run_source(TwoPartitions(versions), make_ctx(counting_handler({})), sink)
    assert [k.split("/")[2] for k in result.manifests] == ["dt=2026-12-02"]
    entry = read_manifest(tmp_path, "2026-12-02")["files"]["c.zip"]
    assert entry["version"] == "v1" and entry["ingested_at"] is None
