"""CCEE — Dados horários de consumo (CONSUMO_HORARIO_PERFIL_AGENTE).

Portal Dados Abertos CCEE (CKAN): dataset `consumo_horario_perfil_agente`, um recurso por
mês de referência (`consumo_horario_perfil_agente_YYYYMM`), com consumo bruto, ajustado e
no ponto de conexão por agente, ativo de carga, ramo de atividade e distribuidora, por
período de comercialização (hora).

A CCEE recontabiliza meses recentes, então por padrão o job reconfere os
CCEE_MONTHS_BACK recursos mais recentes; um mês só é baixado de novo se o recurso mudou.

Atenção: o portal da CCEE tem firewall próprio e pode responder 403 ("acesso bloqueado")
para alguns IPs. Se acontecer na AWS, abra chamado na CCEE com o Error Code da página
para liberar o acesso; o job não tenta contornar o bloqueio.

Landing: ccee/consumo_horario_perfil_agente/dt=<YYYY-MM-01>/<recurso>.<ext>
"""

from __future__ import annotations

import logging
import re
from datetime import date

from dlh_ingest.sources.base import DownloadItem, RunContext, Source, parse_ref
from dlh_ingest.sources.ckan import CkanClient
from dlh_ingest.timeutil import local_iso

log = logging.getLogger(__name__)

CKAN_URL = "https://dadosabertos.ccee.org.br"
PACKAGE = "consumo_horario_perfil_agente"
RESOURCE_MONTH = re.compile(rf"^{PACKAGE}_(\d{{4}})(\d{{2}})$", re.IGNORECASE)
EXTENSIONS = {
    "CSV": "csv",
    "GZIP": "csv.gz",
    "GZ": "csv.gz",
    "ZIP": "zip",
    "PARQUET": "parquet",
    "JSON": "json",
}


def resource_month(name: str) -> date | None:
    match = RESOURCE_MONTH.match(name.strip())
    return date(int(match.group(1)), int(match.group(2)), 1) if match else None


class CceeConsumoHorario(Source):
    name = "ccee_consumo_horario"
    description = "CCEE: consumo horário por perfil de agente (mensal)"
    fonte = "ccee"
    entidade = PACKAGE

    publisher = "Câmara de Comercialização de Energia Elétrica (CCEE)"
    homepage = f"{CKAN_URL}/dataset/{PACKAGE}"
    update_frequency = "mensal (recontabilizações refazem meses anteriores)"
    file_format = "CSV compactado (GZIP), um arquivo por mês de referência"

    def plan(self, ctx: RunContext) -> list[DownloadItem]:
        ckan = CkanClient(CKAN_URL, ctx.client, retries=ctx.settings.http_retries)
        package = ckan.package_show(PACKAGE)

        by_month: dict[date, dict] = {}
        for res in package.get("resources", []):
            month = resource_month(res.get("name") or "")
            if month and res.get("url"):
                by_month[month] = res

        if ctx.ref:
            target = parse_ref(ctx.ref)
            if target not in by_month:
                raise RuntimeError(f"CCEE ainda não publicou {PACKAGE} para {ctx.ref}")
            months = [target]
        else:
            months = sorted(by_month)[-ctx.settings.ccee_months_back :]

        items = []
        for month in months:
            res = by_month[month]
            ext = EXTENSIONS.get((res.get("format") or "").upper(), "bin")
            version = ":".join(
                str(res.get(k) or "") for k in ("id", "last_modified", "metadata_modified", "size")
            )
            items.append(
                DownloadItem(
                    fonte=self.fonte,
                    entidade=self.entidade,
                    dt=month,
                    filename=f"{res['name']}.{ext}",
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
            )
        log.info("ccee_consumo_horario: meses %s", [m.strftime("%Y-%m") for m in months])
        return items
