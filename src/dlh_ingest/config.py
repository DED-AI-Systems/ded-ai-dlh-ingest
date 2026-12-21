"""Configuração lida de variáveis de ambiente.

Em produção, todas vêm do SSM Parameter Store (/ded-ai-dlh/ingest/* e /ded-ai-dlh/s3/*):
a stack terraform/ingest do ded-ai-infra injeta cada parâmetro no job do AWS Batch.
Localmente, use um arquivo .env (veja .env.example).
"""

from __future__ import annotations

import os
from dataclasses import dataclass, field

from dlh_ingest import __version__

DEFAULT_USER_AGENT = f"ded-ai-dlh-ingest/{__version__} (+https://github.com/DED-AI-Systems/ded-ai-dlh-ingest)"


def load_dotenv(path: str | os.PathLike = ".env") -> list[str]:
    """Carrega KEY=VALUE de um .env (desenvolvimento local), sem sobrescrever o ambiente.

    Na AWS não existe .env: as variáveis vêm do SSM pelo job definition do Batch.
    Retorna as chaves carregadas.
    """
    from pathlib import Path

    file = Path(path)
    if not file.is_file():
        return []
    loaded = []
    for raw in file.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.removeprefix("export ").split("=", 1)
        key, value = key.strip(), value.strip()
        if len(value) >= 2 and value[0] == value[-1] and value[0] in {'"', "'"}:
            value = value[1:-1]
        if key and key not in os.environ:
            os.environ[key] = value
            loaded.append(key)
    return loaded


def _int(name: str, default: int) -> int:
    value = os.environ.get(name)
    return int(value) if value else default


def _list(name: str) -> list[str]:
    """Lista separada por vírgula. Vazio ou "*" = sem filtro (o SSM não aceita valor vazio)."""
    value = os.environ.get(name, "").strip()
    if value in {"", "*"}:
        return []
    return [item.strip() for item in value.split(",") if item.strip()]


@dataclass(frozen=True)
class Settings:
    # Destino: bucket da landing (produção) ou pasta local (desenvolvimento).
    landing_bucket: str | None = None
    local_output_dir: str | None = None
    aws_region: str = "us-east-1"

    # HTTP
    user_agent: str = DEFAULT_USER_AGENT
    http_timeout_s: int = 120
    http_retries: int = 4

    # Upload multipart (memória ≈ chunk × concorrência).
    s3_chunk_mb: int = 64
    s3_concurrency: int = 4

    # Fontes executadas por "run --all" (vazio = todas registradas).
    enabled_sources: list[str] = field(default_factory=list)

    # Parâmetros por fonte
    rfb_cnpj_share_token: str = "gn672Ad4CF8N6TK"
    rfb_cnpj_entities: list[str] = field(default_factory=list)
    ccee_months_back: int = 3
    aneel_tarifas_format: str = "CSV"
    pgfn_divida_ativa_entities: list[str] = field(default_factory=list)

    @classmethod
    def from_env(cls) -> Settings:
        return cls(
            landing_bucket=os.environ.get("LANDING_BUCKET") or None,
            local_output_dir=os.environ.get("LOCAL_OUTPUT_DIR") or None,
            aws_region=os.environ.get("AWS_REGION", "us-east-1"),
            user_agent=os.environ.get("INGEST_USER_AGENT", DEFAULT_USER_AGENT),
            http_timeout_s=_int("HTTP_TIMEOUT_S", 120),
            http_retries=_int("HTTP_RETRIES", 4),
            s3_chunk_mb=_int("S3_CHUNK_MB", 64),
            s3_concurrency=_int("S3_CONCURRENCY", 4),
            enabled_sources=_list("INGEST_SOURCES"),
            rfb_cnpj_share_token=os.environ.get("RFB_CNPJ_SHARE_TOKEN", "gn672Ad4CF8N6TK"),
            rfb_cnpj_entities=_list("RFB_CNPJ_ENTITIES"),
            ccee_months_back=_int("CCEE_MONTHS_BACK", 3),
            aneel_tarifas_format=os.environ.get("ANEEL_TARIFAS_FORMAT", "CSV").upper(),
            pgfn_divida_ativa_entities=_list("PGFN_DIVIDA_ATIVA_ENTITIES"),
        )
