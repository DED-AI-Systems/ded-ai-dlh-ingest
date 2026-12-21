"""ANEEL — Tarifas homologadas das distribuidoras de energia elétrica.

Portal de Dados Abertos da ANEEL (CKAN): dataset `tarifas-distribuidoras-energia-eletrica`,
arquivo único com o histórico de TUSD/TE homologadas por distribuidora, subgrupo,
modalidade, posto tarifário e resolução. Formato do download em ANEEL_TARIFAS_FORMAT
(CSV por padrão; PARQUET também é publicado).

O arquivo é um snapshot completo: o `dt` da partição é a data em que a ANEEL atualizou o
recurso, então execuções diárias sem atualização na origem não gravam nada.

Landing: aneel/tarifas_homologadas_distribuidoras/dt=<data da atualização>/<arquivo>
"""

from __future__ import annotations

import logging
from datetime import date, datetime

from dlh_ingest.sources.base import DownloadItem, RunContext, Source
from dlh_ingest.sources.ckan import CkanClient
from dlh_ingest.timeutil import local_iso, to_local, today

log = logging.getLogger(__name__)

CKAN_URL = "https://dadosabertos.aneel.gov.br"
PACKAGE = "tarifas-distribuidoras-energia-eletrica"
RESOURCE_PREFIX = "tarifas-homologadas-distribuidoras-energia-eletrica"


def _updated_on(res: dict) -> date:
    stamp = res.get("last_modified") or res.get("metadata_modified") or res.get("created")
    if not stamp:
        return today()
    # O CKAN grava em UTC (sem fuso): a data da partição é a de Brasília.
    return to_local(datetime.fromisoformat(stamp)).date()


class AneelTarifas(Source):
    name = "aneel_tarifas"
    description = "ANEEL: tarifas homologadas das distribuidoras (snapshot)"
    fonte = "aneel"
    entidade = "tarifas_homologadas_distribuidoras"

    publisher = "Agência Nacional de Energia Elétrica (ANEEL)"
    homepage = f"{CKAN_URL}/dataset/{PACKAGE}"
    update_frequency = "diária (snapshot completo)"
    file_format = "CSV UTF-8, separador ';', com cabeçalho"

    def plan(self, ctx: RunContext) -> list[DownloadItem]:
        fmt = ctx.settings.aneel_tarifas_format
        ckan = CkanClient(CKAN_URL, ctx.client, retries=ctx.settings.http_retries)
        package = ckan.package_show(PACKAGE)

        candidates = [
            r
            for r in package.get("resources", [])
            if (r.get("format") or "").upper() == fmt
            and (r.get("name") or "").lower().startswith(RESOURCE_PREFIX)
        ]
        if not candidates:
            raise RuntimeError(f"Recurso {fmt} não encontrado em {PACKAGE}")
        res = max(candidates, key=_updated_on)

        filename = res["url"].rsplit("/", 1)[-1] or f"{RESOURCE_PREFIX}.{fmt.lower()}"
        version = ":".join(str(res.get(k) or "") for k in ("id", "last_modified", "size"))
        item = DownloadItem(
            fonte=self.fonte,
            entidade=self.entidade,
            dt=_updated_on(res),
            filename=filename,
            url=res["url"],
            version=version,
            size=res.get("size"),
            source_metadata={
                "ckan_portal": CKAN_URL,
                "ckan_package": PACKAGE,
                "ckan_resource_id": res.get("id"),
                "ckan_resource_name": res.get("name"),
                "format": res.get("format"),
                "last_modified": local_iso(res.get("last_modified") or res.get("metadata_modified")),
                "license": package.get("license_title") or package.get("license_id") or None,
            },
        )
        log.info("aneel_tarifas: %s atualizado em %s", filename, item.dt)
        return [item]
