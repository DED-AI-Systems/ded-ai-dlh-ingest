from __future__ import annotations

from datetime import date

import httpx
import pytest

from dlh_ingest.sources.pgfn_divida_ativa import (
    PgfnDividaAtiva,
    parse_index,
    parse_quarter_ref,
    quarter_dt,
    system_of,
)


def index(*names: str) -> str:
    links = "".join(f'<li><a href="{n}"> {n}</a></li>' for n in names)
    parent = '<li><a href="/">Parent Directory</a></li>'
    return f"<html><body><h1>Index of /</h1><ul>{parent}{links}</ul></body></html>"


def pgfn_handler(request: httpx.Request) -> httpx.Response:
    path = request.url.path
    if path == "/":
        return httpx.Response(
            200,
            text=index(
                "2026_trimestre_02/",
                "2026_trimestre_03/",
                "Dados_abertos_FGTS.zip",
                "Portal_da_Cidadania_Tributaria/",
            ),
        )
    if path == "/2026_trimestre_03/":
        return httpx.Response(
            200,
            text=index(
                "Dados_abertos_FGTS.zip", "Dados_abertos_Previdenciario.zip", "Dados_abertos_Sistema_SIDA.zip"
            ),
        )
    if path == "/2026_trimestre_02/":
        return httpx.Response(
            200, text=index("Dados_abertos_Nao_Previdenciario.zip", "Dados_abertos_FGTS.zip")
        )
    if request.method == "HEAD" and path.endswith(".zip"):
        return httpx.Response(
            200,
            headers={
                "etag": f'"etag-{path.rsplit("/", 1)[-1]}"',
                "content-length": "123",
                "last-modified": "Wed, 21 Oct 2026 16:54:03 GMT",
            },
        )
    return httpx.Response(404)


def test_helpers():
    assert parse_index(index("a/", "b.zip")) == ["a/", "b.zip"]
    assert parse_quarter_ref("2026-T3") == (2026, 3)
    assert parse_quarter_ref("2026-q1") == (2026, 1)
    assert parse_quarter_ref("2026-08") == (2026, 3)
    with pytest.raises(ValueError):
        parse_quarter_ref("2026-T5")
    assert quarter_dt(2026, 3) == date(2026, 9, 1)
    assert system_of("Dados_abertos_Sistema_SIDA.zip") == "nao_previdenciario"
    assert system_of("Dados_abertos_Nao_Previdenciariozip.zip") == "nao_previdenciario"
    assert system_of("Dados_abertos_FGTS.zip") == "fgts"
    assert system_of("dicionario.xlsx") is None


def test_pgfn_latest_quarter(make_ctx):
    items = PgfnDividaAtiva().plan(make_ctx(pgfn_handler))
    assert {i.entidade for i in items} == {
        "divida_ativa_fgts",
        "divida_ativa_previdenciario",
        "divida_ativa_nao_previdenciario",
    }
    assert all(i.fonte == "pgfn" and i.dt == date(2026, 9, 1) for i in items)
    sida = next(i for i in items if i.entidade == "divida_ativa_nao_previdenciario")
    assert sida.url == "https://dadosabertos.pgfn.gov.br/2026_trimestre_03/Dados_abertos_Sistema_SIDA.zip"
    assert sida.version == "etag-Dados_abertos_Sistema_SIDA.zip:123" and sida.size == 123
    assert sida.source_metadata["quarter"] == "2026-T3"
    assert sida.source_metadata["last_modified"].endswith("-03:00")


def test_pgfn_ref_and_entity_filter(make_ctx):
    items = PgfnDividaAtiva().plan(make_ctx(pgfn_handler, ref="2026-T2", entities=["nao_previdenciario"]))
    assert [i.filename for i in items] == ["Dados_abertos_Nao_Previdenciario.zip"]
    assert items[0].dt == date(2026, 6, 1)


def test_pgfn_missing_quarter_is_clear_error(make_ctx):
    with pytest.raises(httpx.HTTPStatusError):
        PgfnDividaAtiva().plan(make_ctx(pgfn_handler, ref="2026-T4"))
