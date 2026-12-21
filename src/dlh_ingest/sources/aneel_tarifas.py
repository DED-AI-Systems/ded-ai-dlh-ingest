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
from dlh_ingest.timeutil import to_local, today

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
        )
        log.info("aneel_tarifas: %s atualizado em %s", filename, item.dt)
        return [item]
