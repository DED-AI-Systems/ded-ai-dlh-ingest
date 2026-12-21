"""Fuso horário do projeto: todos os horários gravados e logados ficam em UTC-3.

America/Sao_Paulo por padrão (DLH_TIMEZONE muda). Não depende do fuso do sistema: no
AWS Batch o container roda em UTC, e mesmo assim tudo sai no horário de Brasília.
"""

from __future__ import annotations

import os
from datetime import UTC, date, datetime
from zoneinfo import ZoneInfo

TZ = ZoneInfo(os.environ.get("DLH_TIMEZONE", "America/Sao_Paulo"))


def now() -> datetime:
    """Agora, com fuso (ex.: 2026-12-21T17:07:00-03:00)."""
    return datetime.now(TZ)


def today() -> date:
    return now().date()


def to_local(value: datetime) -> datetime:
    """Converte para o fuso do projeto. Horário sem fuso é tratado como UTC."""
    if value.tzinfo is None:
        value = value.replace(tzinfo=UTC)
    return value.astimezone(TZ)


def from_timestamp(seconds: float) -> datetime:
    return datetime.fromtimestamp(seconds, TZ)


def local_iso(value: str | None) -> str | None:
    """Horário vindo da origem (ISO do CKAN em UTC ou HTTP/WebDAV em GMT) em UTC-3 (ISO 8601)."""
    if not value:
        return None
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError:
        from email.utils import parsedate_to_datetime

        try:
            parsed = parsedate_to_datetime(value)
        except TypeError, ValueError:
            return value  # formato desconhecido: grava como veio
    return to_local(parsed).isoformat()
