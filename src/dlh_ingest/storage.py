"""Destinos da landing: S3 (produção) ou pasta local (desenvolvimento).

Layout (docs/convencoes.md do ded-ai-infra):
    <fonte>/<entidade>/dt=YYYY-MM-DD/<arquivo-original>

Cada objeto guarda a "versão" da origem (ETag, last_modified...) em metadado. Uma nova
execução compara essa versão e pula o arquivo se nada mudou: o job é idempotente e pode
ser reexecutado pelo Airflow sem baixar gigabytes de novo.
"""

from __future__ import annotations

import io
import json
import logging
from collections.abc import Iterable, Iterator
from datetime import date
from pathlib import Path
from typing import Protocol

log = logging.getLogger(__name__)

VERSION_KEY = "source-version"
URL_KEY = "source-url"


def landing_key(fonte: str, entidade: str, dt: date, filename: str) -> str:
    return f"{fonte}/{entidade}/dt={dt.isoformat()}/{filename}"


class Sink(Protocol):
    def describe(self, key: str) -> str: ...

    def get_version(self, key: str) -> str | None: ...

    def put_stream(
        self,
        key: str,
        chunks: Iterable[bytes],
        *,
        version: str,
        source_url: str,
        extra: dict[str, str] | None = None,
    ) -> int: ...

    def read_text(self, key: str) -> str | None: ...

    def write_text(self, key: str, text: str) -> None: ...

    def list_keys(self, prefix: str) -> Iterator[str]: ...

    def delete(self, key: str) -> None: ...


class IterStream(io.RawIOBase):
    """Expõe um iterador de bytes como arquivo legível (para upload_fileobj sem disco)."""

    def __init__(self, chunks: Iterable[bytes]):
        self._it: Iterator[bytes] = iter(chunks)
        self._buf = b""
        self.bytes_read = 0

    def readable(self) -> bool:
        return True

    def readinto(self, b) -> int:
        while not self._buf:
            try:
                self._buf = next(self._it)
            except StopIteration:
                return 0
        n = min(len(b), len(self._buf))
        b[:n] = self._buf[:n]
        self._buf = self._buf[n:]
        self.bytes_read += n
        return n


class S3Sink:
    def __init__(self, bucket: str, *, region: str, chunk_mb: int = 64, concurrency: int = 4, client=None):
        import boto3
        from boto3.s3.transfer import TransferConfig

        self.bucket = bucket
        self.s3 = client or boto3.client("s3", region_name=region)
        self.transfer = TransferConfig(
            multipart_threshold=chunk_mb * 1024 * 1024,
            multipart_chunksize=chunk_mb * 1024 * 1024,
            max_concurrency=concurrency,
            use_threads=concurrency > 1,
        )

    def describe(self, key: str) -> str:
        return f"s3://{self.bucket}/{key}"

    def get_version(self, key: str) -> str | None:
        from botocore.exceptions import ClientError

        try:
            head = self.s3.head_object(Bucket=self.bucket, Key=key)
        except ClientError as exc:
            if exc.response.get("Error", {}).get("Code") in {"404", "NoSuchKey", "NotFound"}:
                return None
            raise
        return head.get("Metadata", {}).get(VERSION_KEY)

    def put_stream(
        self,
        key: str,
        chunks: Iterable[bytes],
        *,
        version: str,
        source_url: str,
        extra: dict[str, str] | None = None,
    ) -> int:
        stream = IterStream(chunks)
        metadata = {VERSION_KEY: version, URL_KEY: source_url[:1024], **(extra or {})}
        self.s3.upload_fileobj(
            io.BufferedReader(stream, buffer_size=1024 * 1024),
            self.bucket,
            key,
            # ChecksumAlgorithm: o S3 confere a integridade de cada parte do upload.
            ExtraArgs={"Metadata": metadata, "ChecksumAlgorithm": "SHA256"},
            Config=self.transfer,
        )
        return stream.bytes_read

    def read_text(self, key: str) -> str | None:
        from botocore.exceptions import ClientError

        try:
            body = self.s3.get_object(Bucket=self.bucket, Key=key)["Body"].read()
        except ClientError as exc:
            if exc.response.get("Error", {}).get("Code") in {"404", "NoSuchKey", "NotFound"}:
                return None
            raise
        return body.decode("utf-8")

    def write_text(self, key: str, text: str) -> None:
        self.s3.put_object(
            Bucket=self.bucket, Key=key, Body=text.encode("utf-8"), ContentType="application/json"
        )

    def list_keys(self, prefix: str) -> Iterator[str]:
        paginator = self.s3.get_paginator("list_objects_v2")
        for page in paginator.paginate(Bucket=self.bucket, Prefix=prefix):
            for obj in page.get("Contents", []):
                yield obj["Key"]

    def delete(self, key: str) -> None:
        self.s3.delete_object(Bucket=self.bucket, Key=key)


class LocalSink:
    """Grava em disco, com um <arquivo>.meta.json ao lado guardando a versão da origem."""

    def __init__(self, root: str | Path):
        self.root = Path(root)

    def _path(self, key: str) -> Path:
        return self.root / key

    def describe(self, key: str) -> str:
        return str(self._path(key))

    def get_version(self, key: str) -> str | None:
        meta = self._path(key).with_name(self._path(key).name + ".meta.json")
        if not meta.exists() or not self._path(key).exists():
            return None
        return json.loads(meta.read_text(encoding="utf-8")).get(VERSION_KEY)

    def put_stream(
        self,
        key: str,
        chunks: Iterable[bytes],
        *,
        version: str,
        source_url: str,
        extra: dict[str, str] | None = None,
    ) -> int:
        path = self._path(key)
        path.parent.mkdir(parents=True, exist_ok=True)
        tmp = path.with_name(path.name + ".part")
        written = 0
        with tmp.open("wb") as fh:
            for chunk in chunks:
                fh.write(chunk)
                written += len(chunk)
        tmp.replace(path)
        meta = path.with_name(path.name + ".meta.json")
        meta.write_text(
            json.dumps({VERSION_KEY: version, URL_KEY: source_url, **(extra or {})}), encoding="utf-8"
        )
        return written

    def read_text(self, key: str) -> str | None:
        path = self._path(key)
        return path.read_text(encoding="utf-8") if path.exists() else None

    def write_text(self, key: str, text: str) -> None:
        path = self._path(key)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text, encoding="utf-8")

    def list_keys(self, prefix: str) -> Iterator[str]:
        if not self.root.exists():
            return
        for path in sorted(self.root.rglob("*")):
            key = path.relative_to(self.root).as_posix()
            if path.is_file() and key.startswith(prefix) and not key.endswith((".meta.json", ".part")):
                yield key

    def delete(self, key: str) -> None:
        path = self._path(key)
        path.unlink(missing_ok=True)
        path.with_name(path.name + ".meta.json").unlink(missing_ok=True)


def build_sink(settings) -> Sink:
    if settings.local_output_dir:
        return LocalSink(settings.local_output_dir)
    if settings.landing_bucket:
        return S3Sink(
            settings.landing_bucket,
            region=settings.aws_region,
            chunk_mb=settings.s3_chunk_mb,
            concurrency=settings.s3_concurrency,
        )
    raise SystemExit("Defina LANDING_BUCKET (S3) ou LOCAL_OUTPUT_DIR (pasta local).")
