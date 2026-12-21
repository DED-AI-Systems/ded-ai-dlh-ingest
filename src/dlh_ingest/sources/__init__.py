"""Registro das fontes disponíveis. Fonte nova: importe e adicione em SOURCES."""

from dlh_ingest.sources.aneel_tarifas import AneelTarifas
from dlh_ingest.sources.base import DownloadItem, RunContext, Source
from dlh_ingest.sources.ccee_consumo_horario import CceeConsumoHorario
from dlh_ingest.sources.pgfn_divida_ativa import PgfnDividaAtiva
from dlh_ingest.sources.rfb_cnpj import RfbCnpj

SOURCES: dict[str, type[Source]] = {
    cls.name: cls
    for cls in (
        RfbCnpj,
        CceeConsumoHorario,
        AneelTarifas,
        PgfnDividaAtiva,
    )
}

__all__ = ["SOURCES", "DownloadItem", "RunContext", "Source"]
