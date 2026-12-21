"""RFB — Cadastro Nacional da Pessoa Jurídica (dados abertos mensais).

Desde 2025 a Receita publica os arquivos num compartilhamento público do Nextcloud
(arquivos.receitafederal.gov.br). A listagem é feita via WebDAV (PROPFIND), autenticando
com o token do compartilhamento como usuário e senha vazia:

    Dados/Cadastros/CNPJ/<YYYY-MM>/{Empresas0..9, Estabelecimentos0..9, Socios0..9,
                                    Simples, Cnaes, Motivos, Municipios, Naturezas,
                                    Paises, Qualificacoes}.zip

Cada mês tem ~8 GB (Estabelecimentos0.zip passa de 2 GB); o upload é em streaming.
Landing: rfb/cnpj_<entidade>/dt=<YYYY-MM-01>/<Arquivo>.zip
"""

from __future__ import annotations

import logging
import re
import xml.etree.ElementTree as ET
from dataclasses import dataclass
from urllib.parse import unquote

from dlh_ingest.http import with_retry
from dlh_ingest.sources.base import DownloadItem, RunContext, Source, parse_ref, slug
from dlh_ingest.timeutil import local_iso

log = logging.getLogger(__name__)

BASE_URL = "https://arquivos.receitafederal.gov.br/public.php/webdav"
CNPJ_DIR = "Dados/Cadastros/CNPJ"
DAV = "{DAV:}"
MONTH_DIR = re.compile(r"^\d{4}-\d{2}$")
PROPFIND_BODY = (
    '<?xml version="1.0"?><d:propfind xmlns:d="DAV:"><d:prop>'
    "<d:getlastmodified/><d:getcontentlength/><d:getetag/><d:resourcetype/>"
    "</d:prop></d:propfind>"
)


@dataclass(frozen=True)
class DavEntry:
    href: str
    name: str
    is_dir: bool
    size: int | None
    etag: str | None
    last_modified: str | None = None


def parse_propfind(xml_text: str) -> list[DavEntry]:
    root = ET.fromstring(xml_text)
    entries = []
    for resp in root.iter(f"{DAV}response"):
        href = unquote(resp.findtext(f"{DAV}href", default=""))
        prop = resp.find(f"{DAV}propstat/{DAV}prop")
        if prop is None:
            continue
        is_dir = prop.find(f"{DAV}resourcetype/{DAV}collection") is not None
        size = prop.findtext(f"{DAV}getcontentlength")
        etag = prop.findtext(f"{DAV}getetag")
        last_modified = prop.findtext(f"{DAV}getlastmodified")
        entries.append(
            DavEntry(
                href=href,
                name=href.rstrip("/").rsplit("/", 1)[-1],
                is_dir=is_dir,
                size=int(size) if size else None,
                etag=etag.strip('"') if etag else None,
                last_modified=last_modified,
            )
        )
    return entries


def entity_of(filename: str) -> str:
    """Empresas3.zip -> empresas; Simples.zip -> simples."""
    stem = filename.rsplit(".", 1)[0]
    return slug(re.sub(r"\d+$", "", stem))


class RfbCnpj(Source):
    name = "rfb_cnpj"
    description = "Receita Federal: dados abertos do CNPJ (mensal, ~8 GB)"
    fonte = "rfb"

    publisher = "Receita Federal do Brasil (RFB)"
    homepage = "https://arquivos.receitafederal.gov.br/index.php/s/gn672Ad4CF8N6TK"
    update_frequency = "mensal"
    file_format = "ZIP com CSV latin1, separador ';', sem cabeçalho (layout oficial da RFB)"

    def _list(self, ctx: RunContext, path: str) -> list[DavEntry]:
        token = ctx.settings.rfb_cnpj_share_token
        url = f"{BASE_URL}/{path.strip('/')}/"

        def call() -> list[DavEntry]:
            resp = ctx.client.request(
                "PROPFIND",
                url,
                auth=(token, ""),
                headers={"Depth": "1", "Content-Type": "application/xml"},
                content=PROPFIND_BODY,
            )
            resp.raise_for_status()
            return parse_propfind(resp.text)

        entries = with_retry(call, attempts=ctx.settings.http_retries, what=f"PROPFIND {path}")
        # O primeiro item do PROPFIND é a própria pasta.
        return [e for e in entries if e.href.rstrip("/") != f"/public.php/webdav/{path.strip('/')}"]

    def plan(self, ctx: RunContext) -> list[DownloadItem]:
        if ctx.ref:
            month = ctx.ref
            parse_ref(month)
        else:
            months = sorted(e.name for e in self._list(ctx, CNPJ_DIR) if e.is_dir and MONTH_DIR.match(e.name))
            if not months:
                raise RuntimeError("Nenhuma pasta YYYY-MM encontrada no compartilhamento do CNPJ")
            month = months[-1]
        dt = parse_ref(month)

        wanted = {slug(e) for e in (ctx.entities or ctx.settings.rfb_cnpj_entities)}
        token = ctx.settings.rfb_cnpj_share_token
        items = []
        for entry in self._list(ctx, f"{CNPJ_DIR}/{month}"):
            if entry.is_dir or not entry.name.lower().endswith(".zip"):
                continue
            entity = entity_of(entry.name)
            if wanted and entity not in wanted:
                continue
            items.append(
                DownloadItem(
                    fonte=self.fonte,
                    entidade=f"cnpj_{entity}",
                    dt=dt,
                    filename=entry.name,
                    url=f"{BASE_URL}/{CNPJ_DIR}/{month}/{entry.name}",
                    version=f"{entry.etag}:{entry.size}",
                    size=entry.size,
                    auth=(token, ""),
                    source_metadata={
                        "webdav_path": f"{CNPJ_DIR}/{month}/{entry.name}",
                        "webdav_etag": entry.etag,
                        "last_modified": local_iso(entry.last_modified),
                        "reference_month": month,
                    },
                )
            )
        log.info("rfb_cnpj: mês %s, %d arquivos", month, len(items))
        return items
