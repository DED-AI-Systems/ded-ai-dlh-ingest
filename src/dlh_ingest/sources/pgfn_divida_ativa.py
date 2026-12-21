"""PGFN — Dívida Ativa da União (dados abertos trimestrais).

A dívida ativa é inscrita e cobrada pela Procuradoria-Geral da Fazenda Nacional (PGFN):
os débitos com a Receita Federal que não são pagos vão para a PGFN e viram dívida ativa
da União. A PGFN publica a base inteira a cada trimestre num servidor Apache com
listagem de diretório:

    https://dadosabertos.pgfn.gov.br/<AAAA>_trimestre_<NN>/
        Dados_abertos_Nao_Previdenciario.zip   (SIDA; a partir de 2026-T3: Dados_abertos_Sistema_SIDA.zip)
        Dados_abertos_Previdenciario.zip
        Dados_abertos_FGTS.zip

Cada ZIP traz CSVs latin1, separador ';', com cabeçalho, um por região
(arquivo_lai_<SISTEMA>_<n>_<AAAAMM>.csv). Pessoas físicas e jurídicas vêm juntas: a coluna
TIPO_PESSOA ("Pessoa física" / "Pessoa jurídica") separa as duas, e a PGFN mascara parte
do CPF. A landing guarda o arquivo oficial sem alteração; o recorte de pessoa física é
feito no refine.

dt = primeiro dia do último mês do trimestre (data-base dos arquivos: 2026_trimestre_03 →
dt=2026-09-01, arquivos *_202609.csv).
Landing: pgfn/divida_ativa_<sistema>/dt=<AAAA-MM-01>/<Arquivo>.zip
"""

from __future__ import annotations

import logging
import re
from datetime import date
from html.parser import HTMLParser

from dlh_ingest.http import with_retry
from dlh_ingest.sources.base import DownloadItem, RunContext, Source, slug
from dlh_ingest.timeutil import local_iso

log = logging.getLogger(__name__)

BASE_URL = "https://dadosabertos.pgfn.gov.br"
QUARTER_DIR = re.compile(r"^(\d{4})_trimestre_0?([1-4])$")
REF = re.compile(r"^(\d{4})-(?:T|Q)([1-4])$|^(\d{4})-(\d{2})$", re.IGNORECASE)

# Nome do arquivo (sem Dados_abertos_ e .zip, minúsculo) -> sistema de origem.
# A PGFN renomeou o não previdenciário para Sistema_SIDA em 2026-T3; os dois viram a mesma
# entidade para a série não quebrar. "Nao_Previdenciariozip" é um erro de nome de 2022-T4.
SYSTEMS = {
    "nao_previdenciario": "nao_previdenciario",
    "nao_previdenciariozip": "nao_previdenciario",
    "sistema_sida": "nao_previdenciario",
    "previdenciario": "previdenciario",
    "fgts": "fgts",
}


class _Links(HTMLParser):
    def __init__(self) -> None:
        super().__init__()
        self.hrefs: list[str] = []

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        if tag == "a":
            href = dict(attrs).get("href")
            if href and not href.startswith(("?", "/", "http")):
                self.hrefs.append(href)


def parse_index(html: str) -> list[str]:
    """Nomes listados numa página "Index of" do Apache (pastas terminam com /)."""
    parser = _Links()
    parser.feed(html)
    return parser.hrefs


def quarter_key(dirname: str) -> tuple[int, int] | None:
    match = QUARTER_DIR.match(dirname.rstrip("/"))
    return (int(match.group(1)), int(match.group(2))) if match else None


def quarter_dt(year: int, quarter: int) -> date:
    """Data-base do trimestre: 1º dia do último mês (T3 -> 01/09)."""
    return date(year, quarter * 3, 1)


def parse_quarter_ref(ref: str) -> tuple[int, int]:
    """2026-T3, 2026-Q3 ou um mês do trimestre (2026-09) -> (2026, 3)."""
    match = REF.match(ref.strip())
    if not match:
        raise ValueError(f"Referência inválida {ref!r}: use AAAA-Tn (ex.: 2026-T3) ou AAAA-MM")
    if match.group(1):
        return int(match.group(1)), int(match.group(2))
    month = int(match.group(4))
    if not 1 <= month <= 12:
        raise ValueError(f"Mês inválido em {ref!r}")
    return int(match.group(3)), (month - 1) // 3 + 1


def system_of(filename: str) -> str | None:
    """Dados_abertos_Sistema_SIDA.zip -> nao_previdenciario; arquivos fora do padrão -> None."""
    if not filename.lower().endswith(".zip"):
        return None
    stem = slug(filename[: -len(".zip")])
    if not stem.startswith("dados_abertos_"):
        return None
    return SYSTEMS.get(stem.removeprefix("dados_abertos_"))


class PgfnDividaAtiva(Source):
    name = "pgfn_divida_ativa"
    description = "PGFN: dívida ativa da União (SIDA, previdenciária e FGTS; PF e PJ), trimestral"
    fonte = "pgfn"

    publisher = "Procuradoria-Geral da Fazenda Nacional (PGFN)"
    homepage = (
        "https://www.gov.br/pgfn/pt-br/assuntos/divida-ativa-da-uniao/transparencia-fiscal-1/dados-abertos"
    )
    update_frequency = "trimestral"
    file_format = (
        "ZIP com CSVs latin1, separador ';', com cabeçalho; pessoa física e jurídica juntas "
        "(coluna TIPO_PESSOA), CPF parcialmente mascarado"
    )

    def _get(self, ctx: RunContext, url: str) -> str:
        def call() -> str:
            resp = ctx.client.get(url)
            resp.raise_for_status()
            return resp.text

        return with_retry(call, attempts=ctx.settings.http_retries, what=f"GET {url}")

    def _head(self, ctx: RunContext, url: str):
        def call():
            resp = ctx.client.head(url)
            resp.raise_for_status()
            return resp

        return with_retry(call, attempts=ctx.settings.http_retries, what=f"HEAD {url}")

    def plan(self, ctx: RunContext) -> list[DownloadItem]:
        if ctx.ref:
            year, quarter = parse_quarter_ref(ctx.ref)
        else:
            quarters = [k for k in map(quarter_key, parse_index(self._get(ctx, f"{BASE_URL}/"))) if k]
            if not quarters:
                raise RuntimeError(f"Nenhuma pasta AAAA_trimestre_NN encontrada em {BASE_URL}/")
            year, quarter = max(quarters)
        folder = f"{year}_trimestre_{quarter:02d}"
        dt = quarter_dt(year, quarter)

        wanted = {slug(e) for e in (ctx.entities or ctx.settings.pgfn_divida_ativa_entities)}
        items = []
        for filename in parse_index(self._get(ctx, f"{BASE_URL}/{folder}/")):
            system = system_of(filename)
            if system is None or (wanted and system not in wanted):
                continue
            url = f"{BASE_URL}/{folder}/{filename}"
            head = self._head(ctx, url)
            etag = (head.headers.get("etag") or "").strip('"') or None
            size = int(head.headers["content-length"]) if head.headers.get("content-length") else None
            last_modified = head.headers.get("last-modified")
            items.append(
                DownloadItem(
                    fonte=self.fonte,
                    entidade=f"divida_ativa_{system}",
                    dt=dt,
                    filename=filename,
                    url=url,
                    version=f"{etag}:{size}" if etag else f"{last_modified}:{size}",
                    size=size,
                    source_metadata={
                        "quarter": f"{year}-T{quarter}",
                        "quarter_folder": folder,
                        "system": system,
                        "http_etag": etag,
                        "last_modified": local_iso(last_modified),
                        "person_types": ["Pessoa física", "Pessoa jurídica"],
                        "pii": "CPF parcialmente mascarado pela PGFN; nome do devedor",
                    },
                )
            )
        if not items:
            raise RuntimeError(
                f"Nenhum arquivo de dívida ativa em {BASE_URL}/{folder}/ (filtro: {wanted or 'todos'})"
            )
        log.info("pgfn_divida_ativa: %s, %d arquivos", folder, len(items))
        return items
